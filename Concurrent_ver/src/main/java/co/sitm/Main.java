package co.sitm;

import co.sitm.master.MasterCoordinator;

public class Main {

    public static void main(String[] args) throws Exception {

        // Argumentos: ruta del CSV, número de workers (opcional) y rutas activas (opcional)
        if (args.length < 1) {
            System.err.println("Uso: java -jar sitm-mio-rf7.jar <ruta_csv> [num_workers] [ruta_rutas_activas]");
            System.exit(1);
        }

        String csvPath   = args[0];
        int    numWorkers = (args.length > 1 && !args[1].isEmpty())
                ? Integer.parseInt(args[1])
                : Runtime.getRuntime().availableProcessors();
        String routesPath = args.length > 2 ? args[2] : null;

        System.out.printf("[MAIN] Archivo: %s | Workers: %d%n",
                csvPath, numWorkers);
        if (routesPath != null) {
            System.out.printf("[MAIN] Rutas Activas: %s%n", routesPath);
        }

        new MasterCoordinator(csvPath, numWorkers, routesPath).run();
    }
}