package co.sitm.master;

import com.zeroc.Ice.*;
import MIO.RouteMonthStats;
import java.util.*;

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

            // Interfaz CLI
            startQueryCLI(servant);

            communicator.waitForShutdown();
        } catch (java.lang.Exception e) {
            e.printStackTrace();
        }
    }

    private static void startQueryCLI(MasterCoordinatorI servant) {
        new Thread(() -> {
            while (!servant.isProcessingComplete()) {
                try { Thread.sleep(1000); } catch (InterruptedException e) { return; }
            }

            System.out.println("\n--- MODO CONSULTA INTERACTIVA ---");
            System.out.println("Escriba 'salir' para terminar.");
            
            Scanner sc = new Scanner(System.in);
            Map<Integer, String> routeNames = servant.getRouteNames();
            Map<Integer, RouteMonthStats> globalResults = servant.getGlobalResults();
            Map<String, RouteMonthStats> aggregatedResults = servant.getAggregatedResults();

            while (true) {
                System.out.print("\nIngrese nombre de ruta (ej: T31) o ID: ");
                String input = sc.nextLine().trim();
                if (input.equalsIgnoreCase("salir")) {
                    System.out.println("Cerrando maestro...");
                    System.exit(0);
                }

                if (input.isEmpty()) continue;

                Integer lineId = null;
                try {
                    lineId = Integer.parseInt(input);
                } catch (NumberFormatException e) {
                    for (Map.Entry<Integer, String> entry : routeNames.entrySet()) {
                        if (entry.getValue().equalsIgnoreCase(input)) {
                            lineId = entry.getKey();
                            break;
                        }
                    }
                }

                if (lineId == null || !globalResults.containsKey(lineId)) {
                    System.out.println("Ruta no encontrada o sin datos.");
                    continue;
                }

                String name = routeNames.getOrDefault(lineId, "ID " + lineId);
                RouteMonthStats global = globalResults.get(lineId);
                System.out.printf("Ruta: %s (ID: %d) | Velocidad Global: %.2f km/h (%d segmentos)%n", 
                        name, lineId, (global.sumSpeed / global.count) * 3.6, global.count);

                System.out.print("Ingrese mes (YYYY-MM) o 'todos' para ver desglose mensual: ");
                String mesInput = sc.nextLine().trim();
                if (mesInput.equalsIgnoreCase("todos")) {
                    final int finalId = lineId;
                    aggregatedResults.entrySet().stream()
                            .filter(e -> e.getKey().startsWith(finalId + "_"))
                            .sorted(Map.Entry.comparingByKey())
                            .forEach(e -> {
                                RouteMonthStats v = e.getValue();
                                String mes = e.getKey().split("_")[1];
                                System.out.printf("  - %s: %.2f km/h (%d segmentos)%n", mes, (v.sumSpeed / v.count) * 3.6, v.count);
                            });
                } else if (!mesInput.isEmpty()) {
                    RouteMonthStats val = aggregatedResults.get(lineId + "_" + mesInput);
                    if (val != null) {
                        System.out.printf("  - %s: %.2f km/h (%d segmentos)%n", mesInput, (val.sumSpeed / val.count) * 3.6, val.count);
                    } else {
                        System.out.println("Sin datos para el mes " + mesInput);
                    }
                }
            }
        }, "CLI-Thread").start();
    }
}

