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
 * WorkerMain con PREFETCHING ASÍNCRONO.
 * Mantiene los hilos de cómputo siempre llenos de datos.
 */
public class WorkerMain {

    private static final long BACKOFF_MIN_MS = 2L;
    private static final long BACKOFF_MAX_MS = 100L;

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

            int[] routesArray = master.registerWorker(workerId, workerIndex);
            System.out.printf("[%s] Registrado (Prefetch Active). Rutas: %d%n", workerId, routesArray.length);

            // Cola local grande para prefetch
            BlockingQueue<byte[]> chunkQueue = new ArrayBlockingQueue<>(1000);
            AtomicLong totalBytes = new AtomicLong(0);
            AtomicLong totalLines = new AtomicLong(0);
            int numThreads = Math.max(1, Runtime.getRuntime().availableProcessors() - 1);

            List<IndependentComputationTask> tasks = new ArrayList<>(numThreads);
            List<Thread> threads = new ArrayList<>(numThreads);

            for (int i = 0; i < numThreads; i++) {
                IndependentComputationTask task = new IndependentComputationTask(
                        chunkQueue, routesArray, totalBytes, totalLines);
                tasks.add(task);
                Thread t = new Thread(task, workerId + "-engine-" + i);
                threads.add(t);
                t.start();
            }

            // ── Hilo de LOGGER ──
            long startTime = System.currentTimeMillis();
            Thread logger = new Thread(() -> {
                while (!Thread.currentThread().isInterrupted()) {
                    try {
                        Thread.sleep(5000);
                        double sec = (System.currentTimeMillis() - startTime) / 1000.0;
                        System.out.printf("[%s] %,d líneas | %.2f MB/s%n",
                                workerId, totalLines.get(), (totalBytes.get() / 1024.0 / 1024.0) / sec);
                    } catch (InterruptedException e) { break; }
                }
            }, workerId + "-logger");
            logger.setDaemon(true);
            logger.start();

            // ── HILO DE PREFETCH (Elimina esperas de red) ──
            System.out.printf("[%s] Iniciando Prefetch Loop...%n", workerId);
            long backoffMs = BACKOFF_MIN_MS;

            while (true) {
                try {
                    byte[] chunk = master.pullChunk(workerIndex);

                    if (ReliableSignaling.isWaitSignal(chunk)) {
                        java.lang.Thread.sleep(backoffMs);
                        backoffMs = Math.min(backoffMs + 2, BACKOFF_MAX_MS);
                        continue;
                    }

                    if (ReliableSignaling.isEOF(chunk)) break;

                    backoffMs = BACKOFF_MIN_MS;
                    chunkQueue.put(chunk);

                } catch (java.lang.Exception e) {
                    java.lang.Thread.sleep(500);
                }
            }

            // ── FINALIZACIÓN ──
            for (int i = 0; i < numThreads; i++) chunkQueue.put(ReliableSignaling.EOF_SIGNAL);
            for (Thread t : threads) t.join();
            logger.interrupt();

            Map<String, RouteMonthStats> finalResults = ResultAggregator.aggregate(tasks);
            master.submitResult(workerId, finalResults);
            System.out.printf("[%s] Proceso completo.%n", workerId);

        } catch (java.lang.Exception e) {
            e.printStackTrace();
        }
    }
}
