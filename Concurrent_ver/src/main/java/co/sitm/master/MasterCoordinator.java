package co.sitm.master;

import co.sitm.model.RouteMonthKey;
import co.sitm.worker.WorkerTask;

import java.io.*;
import java.util.*;
import java.util.concurrent.*;

/**
 * MASTER-WORKER - VERSIÓN ULTRA-OPTIMIZADA (ZERO-COPY)
 * 
 * Optimizaciones:
 * 1. Lectura por bloques de bytes (1MB) sin crear Strings por línea.
 * 2. Parseo numérico directo desde bytes (evita Integer.parseInt(String)).
 * 3. Filtrado temprano en el Master.
 * 4. Batching de líneas (Strings) para minimizar contención en colas.
 */
public class MasterCoordinator {

    private static final int QUEUE_CAPACITY = 100; // Reducido para evitar saturar la RAM
    private static final int BATCH_SIZE     = 1_000;
    private static final int BUFFER_SIZE    = 1024 * 1024; // 1MB buffer de lectura

    private final String csvPath;
    private final String routesPath;
    private final int    numWorkers;

    private final Set<Integer>         activeRoutes = new HashSet<>();
    private final Map<Integer, String> routeNames   = new HashMap<>();

    public MasterCoordinator(String csvPath, int numWorkers, String routesPath) {
        this.csvPath    = csvPath;
        this.numWorkers = numWorkers;
        this.routesPath = routesPath;
    }

    public void run() throws Exception {
        System.out.println("==============================================");
        System.out.println(" SITM-MIO -- RF7 - Velocidad (Zero-Copy)");
        System.out.println("==============================================");
        
        if (routesPath != null) {
            loadActiveRoutes();
            System.out.printf("[MASTER] Filtro: %d rutas cargadas%n", activeRoutes.size());
        }

        long t0 = System.currentTimeMillis();

        @SuppressWarnings("unchecked")
        ArrayBlockingQueue<List<String>>[] queues = new ArrayBlockingQueue[numWorkers];
        for (int i = 0; i < numWorkers; i++) queues[i] = new ArrayBlockingQueue<>(QUEUE_CAPACITY);

        @SuppressWarnings("unchecked")
        List<String>[] currentBatches = new ArrayList[numWorkers];
        for (int i = 0; i < numWorkers; i++) currentBatches[i] = new ArrayList<>(BATCH_SIZE);

        ExecutorService pool = Executors.newFixedThreadPool(numWorkers);
        List<Future<Map<RouteMonthKey, double[]>>> futures = new ArrayList<>();
        Set<Integer> filterSet = routesPath != null ? activeRoutes : null;
        for (int i = 0; i < numWorkers; i++) {
            futures.add(pool.submit(new WorkerTask(i, queues[i], filterSet)));
        }

        long linesRead = 0;
        long linesRouted = 0;

        try (FileInputStream fis = new FileInputStream(csvPath)) {
            byte[] buffer = new byte[BUFFER_SIZE];
            byte[] lineBuffer = new byte[4096]; // Buffer temporal para una sola línea
            int linePos = 0;
            int bytesRead;

            while ((bytesRead = fis.read(buffer)) != -1) {
                for (int i = 0; i < bytesRead; i++) {
                    byte b = buffer[i];
                    if (b == '\n' || b == '\r') {
                        if (linePos > 0) {
                            if (processRawLine(lineBuffer, linePos, filterSet, currentBatches, queues, numWorkers)) {
                                linesRouted++;
                            }
                            linesRead++;
                            linePos = 0;

                            if (linesRead % 5_000_000 == 0) {
                                printProgress(linesRead, linesRouted, t0);
                            }
                        }
                    } else {
                        if (linePos < lineBuffer.length) {
                            lineBuffer[linePos++] = b;
                        }
                    }
                }
            }
        }

        // Finalización y Agregación
        finishProcessing(currentBatches, queues, futures, pool, t0, linesRead, linesRouted);
    }

    private boolean processRawLine(byte[] b, int len, Set<Integer> filter, 
                                List<String>[] batches, ArrayBlockingQueue<List<String>>[] queues, int k) throws InterruptedException {
        
        int commaCount = 0;
        int lineIdStart = -1, lineIdEnd = -1;
        int lastComma = -1;

        // Búsqueda de campos crítica sobre bytes
        for (int i = 0; i < len; i++) {
            if (b[i] == ',') {
                commaCount++;
                if (commaCount == 7) lineIdStart = i + 1;
                else if (commaCount == 8) lineIdEnd = i;
                lastComma = i;
            }
        }

        if (lineIdStart == -1 || lineIdEnd == -1 || lastComma == -1) return false;

        // Parseo numérico ultra-rápido sin Strings
        int lineId = parseFastInt(b, lineIdStart, lineIdEnd);
        if (filter != null && !filter.contains(lineId)) return false;

        int busId = parseFastInt(b, lastComma + 1, len);
        int slot = Math.abs(busId % k);

        batches[slot].add(new String(b, 0, len)); 

        if (batches[slot].size() >= BATCH_SIZE) {
            queues[slot].put(batches[slot]); // Aquí el Master se sincroniza con los Workers
            batches[slot] = new ArrayList<>(BATCH_SIZE);
        }
        return true;
    }

    private int parseFastInt(byte[] b, int start, int end) {
        int res = 0;
        boolean neg = false;
        int i = start;
        while (i < end && (b[i] == ' ' || b[i] == '"')) i++;
        if (i < end && b[i] == '-') { neg = true; i++; }
        while (i < end && b[i] >= '0' && b[i] <= '9') {
            res = res * 10 + (b[i] - '0');
            i++;
        }
        return neg ? -res : res;
    }

    private void printProgress(long read, long routed, long t0) {
        long elapsed = System.currentTimeMillis() - t0;
        double mbPerSec = (read * 120.0 / 1_000_000.0) / (elapsed / 1000.0);
        System.out.printf("[MASTER] %,15d líneas — %,15d ms — %,15d enviadas (~%.0f MB/s)%n",
                read, elapsed, routed, mbPerSec);
    }

    private void finishProcessing(List<String>[] batches, ArrayBlockingQueue<List<String>>[] queues, 
                                 List<Future<Map<RouteMonthKey, double[]>>> futures, ExecutorService pool, 
                                 long t0, long read, long routed) throws Exception {
        
        for (int i = 0; i < numWorkers; i++) {
            if (!batches[i].isEmpty()) queues[i].put(batches[i]);
            List<String> eof = new ArrayList<>();
            eof.add(WorkerTask.EOF_SIGNAL);
            queues[i].put(eof);
        }

        pool.shutdown();
        pool.awaitTermination(2, TimeUnit.HOURS);

        long tWorkers = System.currentTimeMillis();
        Map<RouteMonthKey, double[]> global = new HashMap<>();
        for (Future<Map<RouteMonthKey, double[]>> f : futures) {
            f.get().forEach((key, val) -> global.merge(key, val, (a, b) -> { a[0] += b[0]; a[1] += b[1]; return a; }));
        }

        long tTotal = System.currentTimeMillis();
        System.out.println("----------------------------------------------");
        System.out.printf("[MASTER] TOTAL: %,d ms | Agregación: %d ms%n", (tTotal - t0), (tTotal - tWorkers));
        
        // Impresión de resultados (mantenemos formato previo)
        System.out.println("\n RF7 -- Velocidad promedio por ruta y mes\n");
        System.out.printf("%-10s %-15s %-10s %-16s %-12s%n", "lineId", "Nombre", "Mes", "Vel. prom (km/h)", "Segmentos");
        System.out.println("-".repeat(70));
        global.entrySet().stream()
                .sorted(Comparator.comparingInt((Map.Entry<RouteMonthKey, double[]> e) -> e.getKey().lineId).thenComparing(e -> e.getKey().yearMonth))
                .forEach(e -> {
                    double[] v = e.getValue();
                    String name = routeNames.getOrDefault(e.getKey().lineId, "N/A");
                    System.out.printf("%-10d %-15s %-10s %-16.2f %,d%n", e.getKey().lineId, name, e.getKey().yearMonth, (v[0]/v[1])*3.6, (long)v[1]);
                });
    }

    private void loadActiveRoutes() {
        try (BufferedReader br = new BufferedReader(new FileReader(routesPath))) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null) {
                String[] parts = line.split(",");
                if (parts.length >= 3) {
                    try {
                        int id = Integer.parseInt(parts[0].replace("\"", ""));
                        activeRoutes.add(id);
                        routeNames.put(id, parts[2].replace("\"", ""));
                    } catch (Exception ignored) {}
                }
            }
        } catch (Exception e) { System.err.println("[MASTER] Error rutas: " + e.getMessage()); }
    }
}