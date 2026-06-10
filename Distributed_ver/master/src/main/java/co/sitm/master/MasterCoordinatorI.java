package co.sitm.master;

import MIO.*;
import co.sitm.master.engine.PartitionDispatcher;
import co.sitm.protocol.ReliableSignaling;
import com.zeroc.Ice.Current;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.Deflater;

/**
 * MasterCoordinator con COMPRESIÓN EN PARALELO.
 * La compresión ocurre en los hilos de Ice, no en el lector de disco.
 */
public class MasterCoordinatorI implements MasterCoordinator {

    private final String csvPath;
    private final int numWorkers;
    private final Map<Integer, String> routeNames = new HashMap<>();
    private final Set<Integer> activeRoutes = new HashSet<>();
    
    private final BlockingQueue<byte[]>[] workerQueues;
    private final PartitionDispatcher dispatcher;
    
    private final Map<String, Map<String, RouteMonthStats>> finalResults = new ConcurrentHashMap<>();
    private final AtomicInteger workersFinished = new AtomicInteger(0);
    private final CountDownLatch startupLatch;
    private final Set<Integer> registeredIndices = ConcurrentHashMap.newKeySet();
    
    // COMPRESIÓN PARALELA: Un compresor por hilo de Ice
    private static final ThreadLocal<Deflater> DEFLATERS = ThreadLocal.withInitial(() -> new Deflater(Deflater.BEST_SPEED));
    private static final ThreadLocal<byte[]> COMPRESS_BUFS = ThreadLocal.withInitial(() -> new byte[ReliableSignaling.GUARANTEED_CHUNK_SIZE * 2]);

    private long startTime;

    @SuppressWarnings("unchecked")
    public MasterCoordinatorI(String csvPath, int numWorkers, String routesPath) {
        this.csvPath = csvPath;
        this.numWorkers = numWorkers;
        this.startupLatch = new CountDownLatch(numWorkers);
        this.workerQueues = new ArrayBlockingQueue[numWorkers];
        
        for (int i = 0; i < numWorkers; i++) {
            workerQueues[i] = new ArrayBlockingQueue<>(200);
        }
        
        this.dispatcher = new PartitionDispatcher(csvPath, numWorkers, workerQueues);
        loadActiveRoutes(routesPath);
    }

    private void loadActiveRoutes(String path) {
        if (path == null) return;
        try (java.io.BufferedReader br = new java.io.BufferedReader(new java.io.FileReader(path))) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null) {
                String[] parts = line.split(",");
                if (parts.length >= 3) {
                    int id = Integer.parseInt(parts[0].replace("\"", "").trim());
                    activeRoutes.add(id);
                    routeNames.put(id, parts[2].replace("\"", "").trim());
                }
            }
        } catch (Exception e) { e.printStackTrace(); }
    }

    public void startProducing() {
        new Thread(() -> {
            try {
                startupLatch.await();
                this.startTime = System.currentTimeMillis();
                dispatcher.start(this.startTime);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }).start();
    }

    @Override
    public byte[] pullChunk(int workerIndex, Current current) {
        if (startupLatch.getCount() > 0) return ReliableSignaling.MASTER_BUSY_SIGNAL;

        try {
            byte[] rawChunk = workerQueues[workerIndex].poll(500, TimeUnit.MILLISECONDS);
            
            if (rawChunk == null && dispatcher.isFinished()) return ReliableSignaling.EOF_SIGNAL;
            if (rawChunk == null || ReliableSignaling.isEOF(rawChunk)) return rawChunk;

            // Pattern: Parallel Compression
            Deflater deflater = DEFLATERS.get();
            byte[] compressBuf = COMPRESS_BUFS.get();
            
            deflater.reset();
            deflater.setInput(rawChunk);
            deflater.finish();
            int size = deflater.deflate(compressBuf);
            
            // LIBERAR BUFFER AL POOL (Crucial para estabilidad)
            dispatcher.releaseBuffer(rawChunk);
            
            return Arrays.copyOf(compressBuf, size);
        } catch (InterruptedException e) {
            return ReliableSignaling.EOF_SIGNAL;
        }
    }

    @Override
    public int[] registerWorker(String workerId, int workerIndex, Current current) {
        if (registeredIndices.add(workerIndex)) startupLatch.countDown();
        return activeRoutes.stream().mapToInt(i -> i).toArray();
    }

    @Override
    public void submitResult(String workerId, Map<String, RouteMonthStats> results, Current current) {
        finalResults.put(workerId, results);
        if (workersFinished.incrementAndGet() == numWorkers) printFinalReport();
    }

    @Override
    public void heartbeat(String workerId, Current current) {}

    @Override
    public void reportError(String workerId, String errorMessage, Current current) {
        System.err.println("[Master] Worker error: " + errorMessage);
    }

    private void printFinalReport() {
        long duration = System.currentTimeMillis() - startTime;
        System.out.println("\n" + "=".repeat(75));
        System.out.println("   RESULTADOS FINALES SITM-MIO (DISTRIBUIDO)");
        System.out.printf("   Tiempo total: %,d ms%n", duration);
        System.out.println("=".repeat(75));

        Map<String, RouteMonthStats> aggregated = new TreeMap<>();
        finalResults.values().forEach(m -> m.forEach((k, v) -> aggregated.merge(k, v, (a, b) -> {
            a.sumSpeed += b.sumSpeed; a.count += b.count; return a;
        })));

        System.out.printf("%-10s %-15s %-10s %-16s %-12s%n", "lineId", "Nombre", "Mes", "Vel. prom (km/h)", "Segmentos");
        System.out.println("-".repeat(75));

        aggregated.forEach((key, stats) -> {
            String[] parts = key.split("_");
            int id = Integer.parseInt(parts[0]);
            System.out.printf("%-10d %-15s %-10s %-16.2f %,d%n", 
                id, routeNames.getOrDefault(id, "N/A"), parts[1], (stats.sumSpeed / stats.count), stats.count);
        });
    }
}
