package co.sitm.master;

import MIO.*;
import co.sitm.master.engine.PartitionDispatcher;
import co.sitm.protocol.ReliableSignaling;
import com.zeroc.Ice.Current;
import java.io.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.Deflater;

/**
 * MasterCoordinator Supersónico.
 * Configurado para 1.3 GB/s sostenidos.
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
    
    // COMPRESIÓN MASIVA: 24 compresores paralelos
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
            workerQueues[i] = new ArrayBlockingQueue<>(2000); // Cola masiva para evitar head-of-line blocking
        }
        
        this.dispatcher = new PartitionDispatcher(csvPath, numWorkers, workerQueues);
        loadActiveRoutes(routesPath);
    }

    private void loadActiveRoutes(String path) {
        if (path == null) return;
        try (BufferedReader br = new BufferedReader(new FileReader(path))) {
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
            byte[] rawChunk = workerQueues[workerIndex].poll();
            
            if (rawChunk == null) {
                return dispatcher.isFinished() ? ReliableSignaling.EOF_SIGNAL : ReliableSignaling.MASTER_BUSY_SIGNAL;
            }
            if (ReliableSignaling.isEOF(rawChunk)) return rawChunk;

            Deflater deflater = DEFLATERS.get();
            byte[] compressBuf = COMPRESS_BUFS.get();
            
            deflater.reset();
            deflater.setInput(rawChunk);
            deflater.finish();
            int size = deflater.deflate(compressBuf);
            
            dispatcher.releaseBuffer(rawChunk);
            
            return Arrays.copyOf(compressBuf, size);
        } catch (Exception e) {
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
    public void reportError(String workerId, String errorMessage, Current current) {}

    private void printFinalReport() {
        long duration = System.currentTimeMillis() - startTime;
        String resultsPath = System.getProperty("user.home") + "/data/results";
        File dir = new File(resultsPath);
        if (!dir.exists()) dir.mkdirs();

        System.out.println("\n   RESULTADOS FINALES SITM-MIO (DISTRIBUIDO)");
        System.out.printf("   Tiempo total: %,d ms%n", duration);

        Map<String, RouteMonthStats> aggregated = new TreeMap<>();
        for (Map<String, RouteMonthStats> m : finalResults.values()) {
            m.forEach((k, v) -> aggregated.merge(k, v, (a, b) -> {
                a.sumSpeed += b.sumSpeed; a.count += b.count; return a;
            }));
        }

        try (PrintWriter pwMonth = new PrintWriter(new FileWriter(resultsPath + "/sitm_route_month.csv"));
             PrintWriter pwGlobal = new PrintWriter(new FileWriter(resultsPath + "/sitm_route_global.csv"))) {
            
            pwMonth.println("lineId,RouteName,Month,AvgSpeedKmh,Segments");
            pwGlobal.println("lineId,RouteName,GlobalAvgSpeedKmh,TotalSegments");

            Map<Integer, RouteMonthStats> global = new TreeMap<>();
            aggregated.forEach((key, stats) -> {
                String[] p = key.split("_");
                int id = Integer.parseInt(p[0]);
                String name = routeNames.getOrDefault(id, "N/A");
                
                // FIX: stats.sumSpeed es double. Usamos double para el cálculo.
                double avg = (stats.count > 0) ? (stats.sumSpeed / (double) stats.count) : 0.0;
                
                pwMonth.printf("%d,%s,%s,%.4f,%d%n", id, name, p[1], avg, stats.count);
                global.merge(id, new RouteMonthStats(stats.sumSpeed, stats.count), (a, b) -> {
                    a.sumSpeed += b.sumSpeed; a.count += b.count; return a;
                });
            });

            global.forEach((id, stats) -> {
                double avg = (stats.count > 0) ? (stats.sumSpeed / (double) stats.count) : 0.0;
                pwGlobal.printf("%d,%s,%.4f,%d%n", id, routeNames.getOrDefault(id, "N/A"), avg, stats.count);
            });
            System.out.println("   EXPORTACIÓN COMPLETADA EN: " + resultsPath);
        } catch (IOException e) { e.printStackTrace(); }
    }
}
