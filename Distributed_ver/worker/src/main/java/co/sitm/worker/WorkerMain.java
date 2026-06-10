package co.sitm.worker;

import MIO.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import com.zeroc.Ice.*;

public class WorkerMain {
    public static void main(String[] args) {
        if (args.length < 2) {
            System.err.println("Usage: WorkerMain <worker_index> <master_host>");
            System.exit(1);
        }

        int workerIndex = Integer.parseInt(args[0]);
        String masterHost = args[1];
        String workerId = "Worker-" + workerIndex;

        InitializationData initData = new InitializationData();
        initData.properties = Util.createProperties();
        initData.properties.setProperty("Ice.MessageSizeMax", "65536"); // 64MB

        try (Communicator communicator = Util.initialize(args, initData)) {
            MasterCoordinatorPrx master = MasterCoordinatorPrx.checkedCast(
                communicator.stringToProxy("Master:default -h " + masterHost + " -p 10000"));
            
            if (master == null) throw new Error("Invalid Master Proxy");

            // 1. Register
            int[] activeRoutesArray = master.registerWorker(workerId, workerIndex);
            Set<Integer> activeRoutes = new HashSet<>();
            for (int r : activeRoutesArray) activeRoutes.add(r);
            System.out.println("[" + workerId + "] Registered. Filter routes: " + activeRoutes.size());

            // 2. Setup High-Performance Engine (32 threads for i9-14900K)
            int numThreads = 32;
            BlockingQueue<byte[]> chunkQueue = new LinkedBlockingQueue<>(200);
            AtomicLong totalBytes = new AtomicLong(0);
            AtomicLong totalLines = new AtomicLong(0);
            
            List<VelocityWorker> computeWorkers = new ArrayList<>();
            List<Thread> workerThreads = new ArrayList<>();
            for (int i = 0; i < numThreads; i++) {
                VelocityWorker vw = new VelocityWorker(chunkQueue, activeRoutes, totalBytes, totalLines);
                computeWorkers.add(vw);
                Thread t = new Thread(vw);
                workerThreads.add(t);
                t.start();
            }

            // 3. Precise Throughput Logger
            long startTime = System.currentTimeMillis();
            Thread logger = new Thread(() -> {
                while (true) {
                    try {
                        Thread.sleep(5000);
                        long now = System.currentTimeMillis();
                        double sec = (now - startTime) / 1000.0;
                        double mb = totalBytes.get() / 1024.0 / 1024.0;
                        if (mb > 0) {
                            System.out.printf("[%s] Progress: %,d lines | Speed: %.2f MB/s%n", 
                                workerId, totalLines.get(), mb / sec);
                        }
                    } catch (InterruptedException e) { break; }
                }
            });
            logger.setDaemon(true);
            logger.start();

            // 4. Robust Pull Loop
            System.out.println("[" + workerId + "] Waiting for synchronization...");
            while (true) {
                try {
                    byte[] chunk = master.pullChunk(workerIndex);
                    if (chunk == null || (chunk.length == 1 && chunk[0] == 0x01)) {
                        Thread.sleep(100);
                        continue;
                    }
                    if (chunk.length == 0) break; // EOF

                    chunkQueue.put(chunk);
                } catch (java.lang.Exception e) {
                    System.err.println("[" + workerId + "] Pull error (retrying): " + e.getMessage());
                    Thread.sleep(1000);
                }
            }

            // 5. Finalize and Wait (Fixes ConcurrentModificationException)
            System.out.println("[" + workerId + "] EOF. Waiting for processing to finish...");
            byte[] eofSignal = new byte[0];
            for (int i = 0; i < numThreads; i++) chunkQueue.put(eofSignal);

            for (Thread t : workerThreads) t.join(); // SYNC POINT

            // 6. Consolidation
            Map<String, RouteMonthStats> finalResults = new HashMap<>();
            for (VelocityWorker vw : computeWorkers) {
                vw.getResults().forEach((k, v) -> {
                    String key = k.toString();
                    RouteMonthStats stats = finalResults.computeIfAbsent(key, x -> new RouteMonthStats(0, 0));
                    stats.sumSpeed += v[0];
                    stats.count += (long)v[1];
                });
            }

            long totalTime = System.currentTimeMillis() - startTime;
            System.out.printf("[%s] COMPLETED in %,d ms. Submitting results.%n", workerId, totalTime);
            master.submitResult(workerId, finalResults);

        } catch (java.lang.Exception e) {
            System.err.println("[FATAL] Worker crashed: " + e.getMessage());
            e.printStackTrace();
        }
    }
}
