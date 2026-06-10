package co.sitm.master;

import MIO.*;
import co.sitm.util.FastCsvParser;
import com.zeroc.Ice.Current;
import java.io.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class MasterCoordinatorI implements MasterCoordinator {

    private final String csvPath;
    private final int numWorkers;
    private final Map<Integer, String> routeNames = new HashMap<>();
    private final Set<Integer> activeRoutes = new HashSet<>();
    
    private final BlockingQueue<byte[]>[] workerQueues;
    private final ByteArrayOutputStream[] chunkBuffers;
    
    private final Map<String, Map<String, RouteMonthStats>> finalResults = new ConcurrentHashMap<>();
    private final AtomicInteger workersFinished = new AtomicInteger(0);
    private final CountDownLatch startupLatch;
    private final Set<Integer> registeredIndices = ConcurrentHashMap.newKeySet();
    
    private volatile boolean fileReadFinished = false;
    private long startTime;

    @SuppressWarnings("unchecked")
    public MasterCoordinatorI(String csvPath, int numWorkers, String routesPath) {
        this.csvPath = csvPath;
        this.numWorkers = numWorkers;
        this.startupLatch = new CountDownLatch(numWorkers);
        this.workerQueues = new LinkedBlockingQueue[numWorkers];
        this.chunkBuffers = new ByteArrayOutputStream[numWorkers];
        
        for (int i = 0; i < numWorkers; i++) {
            workerQueues[i] = new LinkedBlockingQueue<>(200);
            chunkBuffers[i] = new ByteArrayOutputStream(1024 * 1024);
        }
        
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
            System.out.println("[Master] SUCCESS: Loaded " + activeRoutes.size() + " active routes.");
        } catch (Exception e) {
            System.err.println("[Master] ERROR loading routes: " + e.getMessage());
        }
    }

    public void startProducing() {
        new Thread(() -> {
            try {
                System.out.println("[Master] WAITING FOR " + numWorkers + " WORKERS...");
                startupLatch.await();
                System.out.println("[Master] CLUSTER READY. STARTING ENGINE.");
                this.startTime = System.currentTimeMillis();
                produceChunks();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }).start();
    }

    private void produceChunks() {
        try (FileInputStream fis = new FileInputStream(csvPath)) {
            byte[] buffer = new byte[1024 * 1024];
            byte[] lineBuffer = new byte[8192];
            int linePos = 0, bytesRead;
            long totalRead = 0;

            while ((bytesRead = fis.read(buffer)) != -1) {
                for (int i = 0; i < bytesRead; i++) {
                    byte b = buffer[i];
                    if (b == '\n' || b == '\r') {
                        if (linePos > 0) {
                            processLine(lineBuffer, linePos);
                            totalRead++;
                            linePos = 0;
                            if (totalRead % 10000000 == 0) {
                                double elapsed = (System.currentTimeMillis() - startTime) / 1000.0;
                                System.out.printf("[Master] Status: %,d lines | Speed: ~%.2f MB/s%n", 
                                    totalRead, (totalRead * 120.0 / 1024 / 1024) / elapsed);
                            }
                        }
                    } else if (linePos < lineBuffer.length) {
                        lineBuffer[linePos++] = b;
                    }
                }
            }
            for (int i = 0; i < numWorkers; i++) {
                if (chunkBuffers[i].size() > 0) workerQueues[i].put(chunkBuffers[i].toByteArray());
                workerQueues[i].put(new byte[0]); // EOF signal
            }
            fileReadFinished = true;
            System.out.println("[Master] DISK READ COMPLETE. Total: " + totalRead);
        } catch (Exception e) { e.printStackTrace(); }
    }

    private void processLine(byte[] line, int len) throws InterruptedException {
        int lastComma = -1;
        for (int i = len - 1; i >= 0; i--) if (line[i] == ',') { lastComma = i; break; }
        if (lastComma == -1) return;

        int busId = FastCsvParser.parseFastInt(line, lastComma + 1, len);
        int slot = Math.abs(busId % numWorkers);
        
        ByteArrayOutputStream bos = chunkBuffers[slot];
        bos.write(line, 0, len); bos.write('\n');

        if (bos.size() >= 1024 * 1024) {
            workerQueues[slot].put(bos.toByteArray());
            bos.reset();
        }
    }

    @Override
    public byte[] pullChunk(int workerIndex, Current current) {
        // NO BLOQUEAR AQUÍ. Si el clúster no está listo, devolver señal de espera.
        if (startupLatch.getCount() > 0) {
            return new byte[]{0x01}; 
        }

        try {
            // Intentar sacar de la cola con un timeout pequeño
            byte[] chunk = workerQueues[workerIndex].poll(500, TimeUnit.MILLISECONDS);
            
            if (chunk == null && fileReadFinished) return new byte[0];
            if (chunk == null) return new byte[]{0x01}; 
            
            return chunk;
        } catch (InterruptedException e) {
            return new byte[0];
        }
    }

    @Override
    public int[] registerWorker(String workerId, int workerIndex, Current current) {
        if (registeredIndices.add(workerIndex)) {
            System.out.println("[Master] Worker-" + workerIndex + " joined.");
            startupLatch.countDown();
        } else {
            System.out.println("[Master] Worker-" + workerIndex + " re-connected.");
        }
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
