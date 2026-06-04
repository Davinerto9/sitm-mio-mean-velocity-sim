package co.sitm;

import co.sitm.master.MasterCoordinator;

public class Main {

    public static void main(String[] args) throws Exception {

        // Argumentos: ruta del CSV y número de workers (opcional, default 4)
        if (args.length < 1) {
            System.err.println("Uso: java -jar sitm-mio-rf7.jar <ruta_csv> [num_workers]");
            System.exit(1);
        }

        String csvPath   = args[0];
        int    numWorkers = args.length > 1
                ? Integer.parseInt(args[1])
                : Runtime.getRuntime().availableProcessors();

        System.out.printf("[MAIN] Archivo: %s | Workers: %d%n",
                csvPath, numWorkers);

        new MasterCoordinator(csvPath, numWorkers).run();
    }
}