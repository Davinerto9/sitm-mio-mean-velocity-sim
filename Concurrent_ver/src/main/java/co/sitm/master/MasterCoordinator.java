package co.sitm.master;

import co.sitm.model.RouteMonthKey;
import co.sitm.worker.WorkerTask;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

/**
 * PATRÓN BROKER + MASTER-WORKER
 *
 * El Master actúa como lector único y broker:
 *   1. Lee el CSV UNA sola vez (evita k × 70GB de I/O)
 *   2. Por cada línea extrae busId del último campo (sin split completo)
 *   3. Despacha a queue[busId % k] — backpressure automático via put()
 *   4. Envía señal EOF a cada worker al terminar
 *   5. Agrega los resultados parciales
 *
 * Tamaño de cola: 50_000 líneas por worker.
 * RAM: O(buses/k) por worker + O(QUEUE_CAPACITY) por cola — constante.
 */
public class MasterCoordinator {

    private static final int QUEUE_CAPACITY = 10_000; // Capacidad en lotes
    private static final int BATCH_SIZE     = 1_000;  // Líneas por lote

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
        System.out.println(" SITM-MIO -- RF7 - Velocidad promedio por ruta");
        System.out.println("==============================================");
        System.out.printf("[MASTER] Archivo     : %s%n", csvPath);
        if (routesPath != null) {
            System.out.printf("[MASTER] Rutas Act.  : %s%n", routesPath);
            loadActiveRoutes();
            System.out.printf("[MASTER] Filtro      : %d rutas cargadas%n", activeRoutes.size());
        }
        System.out.printf("[MASTER] Workers     : %,10d%n", numWorkers);
        System.out.printf("[MASTER] Batch Size  : %,10d lineas%n", BATCH_SIZE);
        System.out.println("----------------------------------------------");

        long t0 = System.currentTimeMillis();

        // Crear una cola por worker (ahora de listas/lotes)
        @SuppressWarnings("unchecked")
        ArrayBlockingQueue<List<String>>[] queues = new ArrayBlockingQueue[numWorkers];
        for (int i = 0; i < numWorkers; i++) {
            queues[i] = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
        }

        // Lotes actuales por cada worker
        @SuppressWarnings("unchecked")
        List<String>[] currentBatches = new ArrayList[numWorkers];
        for (int i = 0; i < numWorkers; i++) {
            currentBatches[i] = new ArrayList<>(BATCH_SIZE);
        }

        ExecutorService pool = Executors.newFixedThreadPool(numWorkers);
        List<Future<Map<RouteMonthKey, double[]>>> futures = new ArrayList<>();
        Set<Integer> filterSet = routesPath != null ? activeRoutes : null;
        for (int i = 0; i < numWorkers; i++) {
            futures.add(pool.submit(new WorkerTask(i, queues[i], filterSet)));
        }

        long linesRead   = 0;
        long linesRouted = 0;

        try (BufferedReader br = new BufferedReader(
                new InputStreamReader(
                        new FileInputStream(csvPath), StandardCharsets.UTF_8),
                16 * 1024 * 1024)) { // 16MB buffer

            String line;
            while ((line = br.readLine()) != null) {
                linesRead++;
                if (line.isBlank()) continue;

                // --- PRE-FILTRADO EFICIENTE EN EL MASTER ---
                // Buscamos la 7ma coma (lineId) y la última coma (busId) manualmente
                int commaCount = 0;
                int lineIdStart = -1, lineIdEnd = -1;
                int lastComma = -1;

                for (int i = 0; i < line.length(); i++) {
                    if (line.charAt(i) == ',') {
                        commaCount++;
                        if (commaCount == 7) lineIdStart = i + 1;
                        else if (commaCount == 8) lineIdEnd = i;
                        lastComma = i;
                    }
                }

                if (lineIdStart == -1 || lineIdEnd == -1 || lastComma == -1) continue;

                try {
                    // Extraer lineId para filtrar ANTES de enviar al worker
                    String lineIdStr = line.substring(lineIdStart, lineIdEnd).replace("\"", "").trim();
                    int lineId = Integer.parseInt(lineIdStr);

                    // Si hay filtro, solo pasan las del filtro. Si NO hay filtro, pasan todas (incluyendo -1)
                    if (filterSet != null && !filterSet.contains(lineId)) continue;

                    // Extraer busId para routing
                    int busId = Integer.parseInt(line.substring(lastComma + 1).replace("\"", "").trim());
                    int slot  = Math.abs(busId % numWorkers);

                    currentBatches[slot].add(line);
                    
                    if (currentBatches[slot].size() >= BATCH_SIZE) {
                        queues[slot].put(currentBatches[slot]);
                        currentBatches[slot] = new ArrayList<>(BATCH_SIZE);
                    }
                    linesRouted++;

                } catch (Exception ignored) {}

                if (linesRead % 5_000_000 == 0) {
                    long elapsed = System.currentTimeMillis() - t0;
                    double mbPerSec = (linesRead * 120.0 / 1_000_000.0)
                            / (elapsed / 1000.0); // estimado ~120 B/línea
                    System.out.printf("[MASTER] %,15d líneas leídas — %,15d ms — %,15d enviadas (~%.0f MB/s)%n",
                            linesRead, elapsed, linesRouted, mbPerSec);
                }
            }
        }

        // Enviar lotes restantes
        for (int i = 0; i < numWorkers; i++) {
            if (!currentBatches[i].isEmpty()) {
                queues[i].put(currentBatches[i]);
            }
        }

        long tRead = System.currentTimeMillis();
        System.out.printf("[MASTER]     Lectura    : %,15d líneas, %,15d enviadas — %,15d ms%n",
                linesRead, linesRouted, tRead - t0);

        // Señal de fin
        for (int i = 0; i < numWorkers; i++) {
            List<String> eof = new ArrayList<>();
            eof.add(WorkerTask.EOF_SIGNAL);
            queues[i].put(eof);
        }

        pool.shutdown();
        pool.awaitTermination(2, TimeUnit.HOURS);
        
        // ... (resto de la agregación igual)

        long tWorkers = System.currentTimeMillis();
        System.out.printf("[MASTER]     Workers    : completados — %,15d ms%n",
                tWorkers - tRead);

        // ── Fase 4: Agregar resultados parciales ──────────────────────────
        Map<RouteMonthKey, double[]> global = new HashMap<>();
        for (Future<Map<RouteMonthKey, double[]>> f : futures) {
            f.get().forEach((key, val) ->
                    global.merge(key, val, (a, b) -> {
                        a[0] += b[0]; // suma velocidades
                        a[1] += b[1]; // suma conteos
                        return a;
                    })
            );
        }

        long tTotal = System.currentTimeMillis();
        System.out.printf("[MASTER]     Agregación : %,15d combinaciones ruta+mes — %,15d ms%n",
                global.size(), tTotal - tWorkers);
        System.out.println("----------------------------------------------");
        System.out.printf("[MASTER]     TOTAL      : %,15d ms%n", tTotal - t0);
        System.out.println("----------------------------------------------");

        // ── Resultados ────────────────────────────────────────────────────
        System.out.println("\n RF7 -- Velocidad promedio por ruta y mes\n");
        System.out.printf("%-10s %-15s %-10s %-16s %-12s%n",
                "lineId", "Nombre", "Mes", "Vel. prom (km/h)", "Segmentos");
        System.out.println("-".repeat(70));

        global.entrySet().stream()
                .sorted(Comparator
                        .comparingInt((Map.Entry<RouteMonthKey, double[]> e)
                                -> e.getKey().lineId)
                        .thenComparing(e -> e.getKey().yearMonth))
                .forEach(e -> {
                    double[] v = e.getValue();
                    double avgKmh = (v[0] / v[1]) * 3.6;
                    String name = routeNames.getOrDefault(e.getKey().lineId, "N/A");
                    System.out.printf("%-10d %-15s %-10s %-16.2f %,d%n",
                            e.getKey().lineId, name, e.getKey().yearMonth,
                            avgKmh, (long) v[1]);
                });

        // Diagnostico de saturacion
        long totalSegmentos = global.values().stream()
                .mapToLong(v -> (long) v[1]).sum();
        double segPorMs = (double) totalSegmentos / (tTotal - t0);
        System.out.printf("\n[DIAG] Segmentos/ms    : %.2f%n", segPorMs);
        System.out.printf("[DIAG] Lineas/ms       : %.2f%n", (double) linesRead / (tTotal - t0));
        System.out.printf("[DIAG] Workers config  : %d%n", numWorkers);
    }

    private void loadActiveRoutes() {
        try (BufferedReader br = new BufferedReader(new FileReader(routesPath))) {
            br.readLine(); // skip header
            String line;
            while ((line = br.readLine()) != null) {
                String[] parts = line.split(",");
                if (parts.length >= 3) {
                    try {
                        int id = Integer.parseInt(parts[0].replace("\"", ""));
                        String name = parts[2].replace("\"", "");
                        activeRoutes.add(id);
                        routeNames.put(id, name);
                    } catch (Exception ignored) {}
                }
            }
        } catch (Exception e) {
            System.err.println("[MASTER] Error cargando rutas: " + e.getMessage());
        }
    }
}