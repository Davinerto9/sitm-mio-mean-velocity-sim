import co.sitm.visualizer.BusSimulationApp;
import com.zeroc.Ice.*;
import MIO.MasterCoordinatorPrx;
import MIO.TrajectoryQueuePrx;

import javax.swing.SwingUtilities;

public class Main {

    public static void main(String[] args) {
        String masterHost = args.length > 0 ? args[0] : "localhost";
        String linesCsv   = args.length > 1 ? args[1] : "/opt/sitm-mio/lines-241-ActiveGT.csv";

        InitializationData initData = new InitializationData();
        initData.properties = Util.createProperties();
        initData.properties.setProperty("Ice.MessageSizeMax", "65536");

        Communicator communicator = Util.initialize(initData);

        // Proxy al MasterCoordinatorI — servant "Master" en el adaptador del maestro
        MasterCoordinatorPrx master = MasterCoordinatorPrx.checkedCast(
                communicator.stringToProxy("Master:default -h " + masterHost + " -p 10000"));

        // Proxy a TrajectoryQueueServant — servant "TrajectoryQueue" en el mismo adaptador
        TrajectoryQueuePrx queue = TrajectoryQueuePrx.checkedCast(
                communicator.stringToProxy("TrajectoryQueue:default -h " + masterHost + " -p 10000"));

        if (master == null || queue == null) {
            System.err.println("[visualizer] No pude conectar con el maestro en " + masterHost + ":10000");
            communicator.destroy();
            System.exit(1);
        }

        Runtime.getRuntime().addShutdownHook(new Thread(communicator::destroy));
        SwingUtilities.invokeLater(() ->
                new BusSimulationApp(master, queue, linesCsv).setVisible(true));
    }
}
