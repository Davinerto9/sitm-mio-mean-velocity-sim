package co.sitm.worker;

import MIO.*;
import co.sitm.model.RouteMonthKey;
import com.zeroc.Ice.*;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Entry point del nodo Worker.
 *
 * OPTIMIZACIONES vs versión anterior:
 * 1. Backoff exponencial en el pull loop — elimina el polling fijo de 100ms.
 *    El Worker espera progresivamente más si no hay datos, y resetea
 *    el backoff inmediatamente cuando llegan chunks reales.
 *    Rango: 5ms → 320ms. Con chunks de 1MB a 114MB/s el Master produce
 *    ~114 chunks/s — el Worker nunca debería esperar más de 10ms en régimen.
 *
 * 2. Thread pool dimensionado al hardware real:
 *    i9-14900K tiene 24 cores / 32 threads. Usamos N-1 threads para dejar
 *    un thread libre al OS y al pull loop sin competir por CPU.
 *
 * 3. Consolidación sin ConcurrentHashMap:
 *    Los VelocityWorker tienen mapas independientes (sin contención).
 *    El merge final se hace en un solo thread después del join — más rápido
 *    que sincronizar durante el procesamiento.
 *
 * 4. submitResult con mapa ya convertido a RouteMonthStats Ice-serializable
 *    en el thread de consolidación, no dentro del servant Ice.
 */
public class WorkerMain {

    // Backoff: empieza en 5ms, duplica hasta MAX, resetea al recibir datos
    private static final long BACKOFF_MIN_MS =   5L;
    private static final long BACKOFF_MAX_MS = 320L;

    public static void main(String[] args) {
        if (args.length < 2) {
            System.err.println("Uso: WorkerMain <worker_index> <master_host>");
            System.exit(1);
        }

        int    workerIndex = Integer.parseInt(args[0]);
        String masterHost  = args[1];
        String workerId    = "Worker-" + workerIndex;

        // ── Inicialización Ice ────────────────────────────────────────────
        InitializationData initData = new InitializationData();
        initData.properties = Util.createProperties();
        initData.properties.setProperty("Ice.MessageSizeMax", "65536"); // 64 MB

        try (Communicator communicator = Util.initialize(args, initData)) {

            MasterCoordinatorPrx master = MasterCoordinatorPrx.checkedCast(
                communicator.stringToProxy(
                    "Master:default -h " + masterHost + " -p 10000"));
            if (master == null) throw new RuntimeException("Proxy Master inválido");

            // ── Registro ──────────────────────────────────────────────────
            int[] routesArray = master.registerWorker(workerId, workerIndex);
            Set<Integer> activeRoutes = new HashSet<>(routesArray.length * 2);
            for (int r : routesArray) activeRoutes.add(r);
            System.out.printf("[%s] Registrado. Rutas activas: %d%n",
                    workerId, activeRoutes.size());

            // ── Thread Pool ───────────────────────────────────────────────
            // N-1 threads: deja margen para el pull loop y el OS
            int numThreads = Math.max(1,
                    Runtime.getRuntime().availableProcessors() - 1);

            // ArrayBlockingQueue: array circular, menos GC que LinkedBlockingQueue
            BlockingQueue<byte[]> chunkQueue =
                    new ArrayBlockingQueue<>(200);

            AtomicLong totalBytes = new AtomicLong(0);
            AtomicLong totalLines = new AtomicLong(0);

            List<VelocityWorker> velocityWorkers = new ArrayList<>(numThreads);
            List<Thread>         workerThreads   = new ArrayList<>(numThreads);

            for (int i = 0; i < numThreads; i++) {
                VelocityWorker vw = new VelocityWorker(
                        chunkQueue, activeRoutes, totalBytes, totalLines);
                velocityWorkers.add(vw);
                Thread t = new Thread(vw, workerId + "-compute-" + i);
                workerThreads.add(t);
                t.start();
            }

            // ── Logger de progreso ────────────────────────────────────────
            long startTime = System.currentTimeMillis();
            Thread logger = new Thread(() -> {
                while (!Thread.currentThread().isInterrupted()) {
                    try {
                        Thread.sleep(5000);
                        double sec = (System.currentTimeMillis() - startTime) / 1000.0;
                        double mb  = totalBytes.get() / 1024.0 / 1024.0;
                        System.out.printf("[%s] %,d líneas | %.2f MB/s%n",
                                workerId, totalLines.get(), mb / sec);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }, workerId + "-logger");
            logger.setDaemon(true);
            logger.start();

            // ── Pull loop con backoff exponencial ─────────────────────────
            System.out.printf("[%s] Esperando sincronización del cluster...%n", workerId);
            long backoffMs = BACKOFF_MIN_MS;

            while (true) {
                try {
                    byte[] chunk = master.pullChunk(workerIndex);

                    if (chunk == null
                            || (chunk.length == 1 && chunk[0] == 0x01)) {
                        // Cluster no listo o sin datos aún — backoff
                        Thread.sleep(backoffMs);
                        backoffMs = Math.min(backoffMs * 2, BACKOFF_MAX_MS);
                        continue;
                    }

                    if (chunk.length == 0) break; // EOF real

                    // Dato real recibido — resetear backoff
                    backoffMs = BACKOFF_MIN_MS;
                    chunkQueue.put(chunk);

                } catch (java.lang.Exception e) {
                    System.err.printf("[%s] Error en pull (reintentando): %s%n",
                            workerId, e.getMessage());
                    Thread.sleep(1000); // pausa fija en error de red
                }
            }

            // ── Finalización ──────────────────────────────────────────────
            System.out.printf("[%s] EOF recibido. Esperando fin de cómputo...%n", workerId);

            // Señal EOF a cada thread del pool
            for (int i = 0; i < numThreads; i++) {
                chunkQueue.put(VelocityWorker.EOF_SIGNAL);
            }

            // Punto de sincronización — esperar a que todos terminen
            for (Thread t : workerThreads) t.join();
            logger.interrupt();

            // ── Consolidación local ───────────────────────────────────────
            // Merge de los mapas independientes de cada VelocityWorker.
            // Se hace aquí en un solo thread — sin contención, más rápido
            // que ConcurrentHashMap durante el procesamiento.
            Map<String, RouteMonthStats> finalResults = new HashMap<>(8192);

            for (VelocityWorker vw : velocityWorkers) {
                for (Map.Entry<co.sitm.model.RouteMonthKey, double[]> e
                        : vw.getResults().entrySet()) {

                    // Clave Ice: "lineId_YYYY-MM"
                    String key = e.getKey().lineId + "_" + e.getKey().yearMonth;
                    double[] v = e.getValue();

                    RouteMonthStats s = finalResults.computeIfAbsent(
                            key, x -> new RouteMonthStats(0.0, 0L));
                    s.sumSpeed += v[0];
                    s.count    += (long) v[1];
                }
            }

            long totalTime = System.currentTimeMillis() - startTime;
            System.out.printf("[%s] Completado en %,d ms. Enviando resultados...%n",
                    workerId, totalTime);

            master.submitResult(workerId, finalResults);

        } catch (java.lang.Exception e) {
            System.err.println("[FATAL] Worker crashed: " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
        }
    }
}
