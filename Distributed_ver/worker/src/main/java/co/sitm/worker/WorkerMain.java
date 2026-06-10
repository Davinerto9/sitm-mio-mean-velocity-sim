package co.sitm.worker;

import MIO.*;
import co.sitm.protocol.ReliableSignaling;
import co.sitm.worker.engine.IndependentComputationTask;
import co.sitm.worker.engine.ResultAggregator;
import com.zeroc.Ice.*;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Entry point del nodo Worker.
 * Implementa el rol de "Independent Processor" (Figura 3.13).
 */
public class WorkerMain {

    private static final long BACKOFF_MIN_MS = 5L;
    private static final long BACKOFF_MAX_MS = 320L;

    public static void main(String[] args) {
        if (args.length < 2) {
            System.err.println("Uso: WorkerMain <worker_index> <master_host>");
            System.exit(1);
        }

        int    workerIndex = Integer.parseInt(args[0]);
        String masterHost  = args[1];
        String workerId    = "Worker-" + workerIndex;

        InitializationData initData = new InitializationData();
        initData.properties = Util.createProperties();
        initData.properties.setProperty("Ice.MessageSizeMax", "65536"); 

        try (Communicator communicator = Util.initialize(args, initData)) {

            MasterCoordinatorPrx master = MasterCoordinatorPrx.checkedCast(
                communicator.stringToProxy("Master:default -h " + masterHost + " -p 10000"));
            
            if (master == null) throw new RuntimeException("Proxy Master inválido");

            // ── Registro y Obtención de Rutas ──
            int[] routesArray = master.registerWorker(workerId, workerIndex);
            Set<Integer> activeRoutes = new HashSet<>(routesArray.length * 2);
            for (int r : routesArray) activeRoutes.add(r);
            
            System.out.printf("[%s] Registrado (Separable Dependencies). Rutas: %d%n", 
                    workerId, activeRoutes.size());

            // ── Pattern: Thread Pool (3.2.6) ──
            int numThreads = Math.max(1, Runtime.getRuntime().availableProcessors() - 1);
            BlockingQueue<byte[]> chunkQueue = new ArrayBlockingQueue<>(200);

            AtomicLong totalBytes = new AtomicLong(0);
            AtomicLong totalLines = new AtomicLong(0);

            List<IndependentComputationTask> tasks = new ArrayList<>(numThreads);
            List<Thread> threads = new ArrayList<>(numThreads);

            for (int i = 0; i < numThreads; i++) {
                IndependentComputationTask task = new IndependentComputationTask(
                        chunkQueue, activeRoutes, totalBytes, totalLines);
                tasks.add(task);
                Thread t = new Thread(task, workerId + "-engine-" + i);
                threads.add(t);
                t.start();
            }

            // ── Logger de progreso ──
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

            // ── Pattern: Separable Dependencies - Pull Loop (Figura 3.13) ──
            System.out.printf("[%s] Iniciando Pull Loop (Reliable Messaging)...%n", workerId);
            long backoffMs = BACKOFF_MIN_MS;

            while (true) {
                try {
                    // Pattern: Separable Dependencies - requestTask() (Figura 3.13)
                    byte[] chunk = requestTask(master, workerIndex);

                    if (ReliableSignaling.isWaitSignal(chunk)) {
                        Thread.sleep(backoffMs);
                        backoffMs = Math.min(backoffMs * 2, BACKOFF_MAX_MS);
                        continue;
                    }

                    if (ReliableSignaling.isEOF(chunk)) break;

                    backoffMs = BACKOFF_MIN_MS;
                    chunkQueue.put(chunk);

                } catch (java.lang.Exception e) {
                    Thread.sleep(1000);
                }
            }

            // ── Pattern: Fork/Join - JOIN Phase (Figura 3.14) ──
            System.out.printf("[%s] Fin de datos. Ejecutando JOIN...%n", workerId);
            for (int i = 0; i < numThreads; i++) {
                chunkQueue.put(ReliableSignaling.EOF_SIGNAL);
            }

            for (Thread t : threads) t.join();

            // Pattern: Fork/Join - Consolidación mediante ResultAggregator (Join)
            Map<String, RouteMonthStats> finalResults = ResultAggregator.aggregate(tasks);

            System.out.printf("[%s] Cómputo finalizado. Enviando resultados al Master.%n", workerId);
            // Pattern: Separable Dependencies - addPartialResult() (Figura 3.13)
            master.submitResult(workerId, finalResults);

        } catch (java.lang.Exception e) {
            System.err.println("[FATAL] Worker crashed: " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
        }
    }

    /**
     * Implementación de requestTask():Task de la Figura 3.13.
     * Llama al Master (getTask) para obtener una partición de datos.
     */
    private static byte[] requestTask(MasterCoordinatorPrx master, int workerIndex) {
        return master.pullChunk(workerIndex);
    }
}
