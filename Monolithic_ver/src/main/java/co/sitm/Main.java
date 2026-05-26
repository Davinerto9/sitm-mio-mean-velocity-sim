package co.sitm;

import co.sitm.velocityProcessor.RouteVelocityProcessor;

public class Main {

    public static void main(String[] args) throws Exception {

        // Argumentos: ruta del CSV de datagramas y ruta del CSV de rutas activas
        if (args.length < 1) {
            System.err.println("Uso: java -jar sitm-mio-rf7.jar <ruta_csv_datagramas> [ruta_csv_rutas]");
            System.exit(1);
        }

        String csvPath   = args[0];
        String routesPath = args.length > 1 ? args[1] : null;

        System.out.printf("[MAIN] Archivo Datagramas: %s%n", csvPath);
        if (routesPath != null) {
            System.out.printf("[MAIN] Archivo Rutas:      %s%n", routesPath);
        }

        new RouteVelocityProcessor(csvPath, routesPath).run();
    }
}