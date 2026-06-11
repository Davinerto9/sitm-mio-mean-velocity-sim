package co.sitm.master;

import MIO.*;
import co.sitm.master.engine.PartitionDispatcher;
import co.sitm.master.viz.VizScanner;
import co.sitm.protocol.ReliableSignaling;
import com.zeroc.Ice.Current;
import java.io.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.zip.Deflater;

public class MasterCoordinatorI implements MasterCoordinator {

    private final String csvPath;
    private final int numWorkers;
    private final Map<Integer, String> routeNames = new HashMap<>();
    private final Set<Integer> activeRoutes = new HashSet<>();
    
    private final BlockingQueue<byte[]>[] workerQueues;
    private final PartitionDispatcher dispatcher;
    
    private final Map<String, Map<String, RouteMonthStats>> finalResults = new ConcurrentHashMap<>();
    private final Set<Integer> finishedWorkerIndices = ConcurrentHashMap.newKeySet();
    private final Set<Integer> registeredIndices = ConcurrentHashMap.newKeySet();
    private volatile TrajectoryQueueServant vizQueue = null;
    public void setVizQueue(TrajectoryQueueServant q) { this.vizQueue = q; }
    
    private static final ThreadLocal<Deflater> DEFLATERS = ThreadLocal.withInitial(() -> new Deflater(1));
    private static final ThreadLocal<byte[]> COMPRESS_BUFS = ThreadLocal.withInitial(() -> new byte[ReliableSignaling.GUARANTEED_CHUNK_SIZE * 2]);

    private long startTime;

    @SuppressWarnings("unchecked")
    public MasterCoordinatorI(String csvPath, int numWorkers, String routesPath) {
        this.csvPath = csvPath;
        this.numWorkers = numWorkers;
        this.workerQueues = new ArrayBlockingQueue[numWorkers];
        for (int i = 0; i < numWorkers; i++) {
            workerQueues[i] = new ArrayBlockingQueue<>(2000); 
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

    public void launchMasterLoop() {
        new Thread(() -> {
            System.out.println("[Master] STARTING ENGINE IMMEDIATELY (Zero-Wait Mode).");
            this.startTime = System.currentTimeMillis();
            dispatcher.launchMasterLoop(this.startTime);
        }).start();
    }

    @Override
    public byte[] getTask(int workerIndex, Current current) {
        try {
            byte[] rawChunk = dequeueTask(workerIndex);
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
        } catch (Exception e) { return ReliableSignaling.EOF_SIGNAL; }
    }

    /**
     * dequeueTask(): Consumo de datos desde el buffer compartido por parte de los Workers (Figura 3.16).
     */
    private byte[] dequeueTask(int workerIndex) {
        return workerQueues[workerIndex].poll();
    }

    @Override
    public int[] registerWorker(String workerId, int workerIndex, Current current) {
        if (workerIndex < 0 || workerIndex >= numWorkers) {
            System.err.println("[Master] REJECTED connection from " + workerId + " (Invalid Index: " + workerIndex + ")");
            throw new IllegalArgumentException("Invalid workerIndex: " + workerIndex + ". Must be < " + numWorkers);
        }
        registeredIndices.add(workerIndex);
        System.out.println("[Master] Worker connected: " + workerId + " (" + registeredIndices.size() + "/" + numWorkers + ")");
        return activeRoutes.stream().mapToInt(i -> i).toArray();
    }

    @Override
    public void addPartialResult(String workerId, Map<String, RouteMonthStats> results, Current current) {
        finalResults.put(workerId, results);
        
        try {
            int workerIndex = Integer.parseInt(workerId.split("-")[1]);
            finishedWorkerIndices.add(workerIndex);
            System.out.println("[Master] Result received from " + workerId + " (" + finishedWorkerIndices.size() + "/" + numWorkers + " finished)");
        } catch (Exception e) {
            System.err.println("[Master] Error tracking worker index from " + workerId);
        }

        if (finishedWorkerIndices.size() == numWorkers) {
            new Thread(() -> {
                printFinalReport();
                System.out.println("[Master] Shutdown in 5 seconds...");
                try { Thread.sleep(5000); } catch (Exception ignored) {}
                System.exit(0);
            }).start();
        }
    }

    @Override
    public String requestTrajectory(int lineId, long fromTs, long toTs, Current current) {
        if (vizQueue == null) {
            System.err.println("[Master] requestTrajectory: vizQueue no inicializada");
            return "";
        }
        String queryId = java.util.UUID.randomUUID().toString();
        VizScanner scanner = new VizScanner(queryId, csvPath, lineId, fromTs, toTs, vizQueue);
        Thread t = new Thread(scanner, "VizScanner-" + queryId.substring(0, 8));
        t.setDaemon(true);
        t.start();
        System.out.printf("[Master] Viz query %s iniciada (lineId=%d)%n",
                queryId.substring(0, 8), lineId);
        return queryId;
    }

    @Override public void heartbeat(String workerId, Current current) {}
    @Override public void reportError(String workerId, String errorMessage, Current current) {}

    private void printFinalReport() {
        long duration = System.currentTimeMillis() - startTime;
        String resultsPath = System.getProperty("user.home") + "/data/results";
        new File(resultsPath).mkdirs();

        System.out.println("\n   RESULTADOS FINALES (DISTRIBUIDO) - Tiempo: " + duration + " ms");
        Map<String, RouteMonthStats> aggregated = new TreeMap<>();
        long totalSegmentsProcessed = 0;
        for (Map<String, RouteMonthStats> m : finalResults.values()) {
            m.forEach((k, v) -> aggregated.merge(k, v, (a, b) -> { a.sumSpeed += b.sumSpeed; a.count += b.count; return a; }));
        }
        for (RouteMonthStats s : aggregated.values()) totalSegmentsProcessed += s.count;

        try (PrintWriter pwMonth = new PrintWriter(new FileWriter(resultsPath + "/sitm_route_month.csv"));
             PrintWriter pwGlobal = new PrintWriter(new FileWriter(resultsPath + "/sitm_route_global.csv"))) {
            
            pwMonth.println("lineId,RouteName,Month,AvgSpeedKmh,Segments");
            pwGlobal.println("lineId,RouteName,GlobalAvgSpeedKmh,TotalSegments");

            Map<Integer, RouteMonthStats> global = new TreeMap<>();
            aggregated.forEach((key, stats) -> {
                String[] p = key.split("_");
                int id = Integer.parseInt(p[0]);
                String name = routeNames.getOrDefault(id, "N/A");
                double avg = (stats.count > 0) ? (stats.sumSpeed / (double) stats.count) : 0.0;
                pwMonth.printf("%d,%s,%s,%.4f,%d%n", id, name, p[1], avg, stats.count);
                global.merge(id, new RouteMonthStats(stats.sumSpeed, stats.count), (a, b) -> { a.sumSpeed += b.sumSpeed; a.count += b.count; return a; });
            });

            global.forEach((id, stats) -> {
                String name = routeNames.getOrDefault(id, "N/A");
                double avgGlobal = (stats.count > 0) ? (stats.sumSpeed / (double) stats.count) : 0.0;
                pwGlobal.printf("%d,%s,%.4f,%d%n", id, name, avgGlobal, stats.count);
            });
            System.out.println("   TOTAL SEGMENTOS VALIDOS: " + String.format("%,d", totalSegmentsProcessed));
            System.out.println("   EXPORTACION EXITOSA: " + resultsPath);
        } catch (IOException e) { e.printStackTrace(); }
    }
}
