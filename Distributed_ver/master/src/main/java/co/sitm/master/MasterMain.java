package co.sitm.master;

import com.zeroc.Ice.*;

public class MasterMain {
    public static void main(String[] args) {
        if (args.length < 2) {
            System.err.println("Usage: MasterMain <csv_path> <num_workers> [routes_path]");
            System.exit(1);
        }

        String csvPath = args[0];
        int numWorkers = Integer.parseInt(args[1]);
        String routesPath = (args.length > 2) ? args[2] : null;

        InitializationData initData = new InitializationData();
        initData.properties = Util.createProperties();
        initData.properties.setProperty("Ice.MessageSizeMax", "65536"); // 64MB

        // 32 hilos para saturar el i9 con compresión paralela
        int iceThreads = 32;
        initData.properties.setProperty("Ice.ThreadPool.Server.Size", String.valueOf(iceThreads));
        initData.properties.setProperty("Ice.ThreadPool.Server.SizeMax", String.valueOf(iceThreads));

        try (Communicator communicator = Util.initialize(args, initData)) {
            ObjectAdapter adapter = communicator.createObjectAdapterWithEndpoints(
                "MasterAdapter", "default -h 0.0.0.0 -p 10000");
            
            MasterCoordinatorI servant = new MasterCoordinatorI(csvPath, numWorkers, routesPath);
            adapter.add(servant, Util.stringToIdentity("Master"));
            TrajectoryQueueServant vizQueue = new TrajectoryQueueServant();
            adapter.add(vizQueue, Util.stringToIdentity("TrajectoryQueue"));
            servant.setVizQueue(vizQueue);
            adapter.activate();
            
            System.out.println("[Master] Ready on port 10000. Expected workers: " + numWorkers);

            // Start the producer thread
            servant.launchMasterLoop();

            communicator.waitForShutdown();
        } catch (java.lang.Exception e) {
            e.printStackTrace();
        }
    }
}
