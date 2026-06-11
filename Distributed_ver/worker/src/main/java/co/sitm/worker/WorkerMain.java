package co.sitm.worker;

import MIO.*;
import co.sitm.protocol.ReliableSignaling;
import co.sitm.worker.engine.WorkerTask;
import co.sitm.worker.engine.ResultAggregator;
import com.zeroc.Ice.*;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

public class WorkerMain {

    public static void main(String[] args) {
        if (args.length < 2) System.exit(1);

        int    workerIndex = Integer.parseInt(args[0]);
        String masterHost  = args[1];
        String workerId    = "Worker-" + workerIndex;

        InitializationData initData = new InitializationData();
        initData.properties = Util.createProperties();
        initData.properties.setProperty("Ice.MessageSizeMax", "65536"); 

        try (Communicator communicator = Util.initialize(args, initData)) {

            MasterCoordinatorPrx master = MasterCoordinatorPrx.checkedCast(
                communicator.stringToProxy("Master:default -h " + masterHost + " -p 10000"));
            
            int[] routesArray = master.registerWorker(workerId, workerIndex);
            
            BlockingQueue<byte[]> chunkQueue = new ArrayBlockingQueue<>(2000);
            AtomicLong totalBytes = new AtomicLong(0);
            AtomicLong totalLines = new AtomicLong(0);
            
            // FIX CRITICO: En una arquitectura "Separable Dependencies", el Worker DEBE tener 1 solo hilo 
            // de computo para evitar la fragmentación del estado del SortBuffer.
            // Para escalar en multinúcleo, lanzar múltiples instancias de este proceso Worker.
            int numThreads = 1;

            List<WorkerTask> tasks = new ArrayList<>(numThreads);
            List<Thread> threads = new ArrayList<>(numThreads);

            for (int i = 0; i < numThreads; i++) {
                WorkerTask task = new WorkerTask(chunkQueue, routesArray, totalBytes, totalLines);
                tasks.add(task);
                Thread t = new Thread(task, workerId + "-engine-" + i);
                threads.add(t);
                t.start();
            }

            // Logger DAEMON (Informa durante el proceso)
            long startT = System.currentTimeMillis();
            Thread logger = new Thread(() -> {
                while (true) {
                    try {
                        java.lang.Thread.sleep(5000);
                        double sec = (System.currentTimeMillis() - startT) / 1000.0;
                        System.out.printf("[%s] %,d líneas | %.2f MB/s (Queue: %d)%n",
                                workerId, totalLines.get(), (totalBytes.get()/1024.0/1024.0)/sec, chunkQueue.size());
                    } catch (java.lang.Exception e) { break; }
                }
            });
            logger.setDaemon(true);
            logger.start();

            // MULTI-PULL LOOP (TaskRequesters)
            CountDownLatch pullLatch = new CountDownLatch(2);
            for (int i = 0; i < 2; i++) {
                Thread requester = new Thread(() -> {
                    while (true) {
                        try {
                            byte[] chunk = master.getTask(workerIndex);
                            if (ReliableSignaling.isEOF(chunk)) break;
                            if (ReliableSignaling.isWaitSignal(chunk)) {
                                java.lang.Thread.sleep(5);
                                continue;
                            }
                            chunkQueue.put(chunk);
                        } catch (java.lang.Exception e) { try { java.lang.Thread.sleep(500); } catch (java.lang.Exception ignored) {} }
                    }
                    pullLatch.countDown();
                }, workerId + "-TaskRequester-" + i);
                requester.start();
            }

            pullLatch.await();
            // Inyectar EOF a los hilos de cómputo
            for (int i = 0; i < numThreads; i++) chunkQueue.put(ReliableSignaling.EOF_SIGNAL);
            
            // Esperar a que el cómputo termine
            for (Thread t : threads) t.join();

            // LOG FINAL (No-Daemon): Garantiza que el usuario vea el conteo real al 100%
            System.out.printf("[%s] >>> TOTAL FINAL PROCESADO: %,d líneas <<<%n", workerId, totalLines.get());

            // Enviar resultados
            master.addPartialResult(workerId, ResultAggregator.aggregate(tasks));
            System.out.println("[" + workerId + "] RESULTADOS ENVIADOS. CERRANDO...");
            
            // Cierre ordenado
            System.exit(0);

        } catch (java.lang.Exception e) { e.printStackTrace(); }
    }
}
