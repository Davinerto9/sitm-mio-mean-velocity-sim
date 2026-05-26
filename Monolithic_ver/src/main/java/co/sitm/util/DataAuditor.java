package co.sitm.util;

import java.io.*;
import java.util.*;

public class DataAuditor {
    public static void main(String[] args) throws Exception {
        String activeCsv = "D:/FP RING/sitm-mio/lines-241-ActiveGT.csv";
        String datagramsCsv = "D:/FP RING/sitm-mio/datagrams-MiniPilot/datagrams-MiniPilot.csv";

        Set<String> activeRoutes = new HashSet<>();
        try (BufferedReader br = new BufferedReader(new FileReader(activeCsv))) {
            br.readLine(); // skip header
            String line;
            while ((line = br.readLine()) != null) {
                if (line.trim().isEmpty()) continue;
                String[] parts = line.split(",");
                activeRoutes.add(parts[0].replace("\"", "").trim());
            }
        }

        Set<String> foundInDatagrams = new HashSet<>();
        long totalLines = 0;
        try (BufferedReader br = new BufferedReader(new FileReader(datagramsCsv))) {
            String line;
            while ((line = br.readLine()) != null) {
                totalLines++;
                if (line.trim().isEmpty()) continue;
                String[] parts = line.split(",");
                if (parts.length > 7) {
                    String id = parts[7].replace("\"", "").trim();
                    if (activeRoutes.contains(id)) {
                        foundInDatagrams.add(id);
                    }
                }
            }
        }

        System.out.println("--- AUDITORIA DE DATOS ---");
        System.out.println("Total líneas procesadas: " + totalLines);
        System.out.println("Rutas activas definidas: " + activeRoutes.size());
        System.out.println("Rutas activas encontradas en datagramas (Col 7): " + foundInDatagrams.size());

        List<String> missing = new ArrayList<>();
        for (String r : activeRoutes) {
            if (!foundInDatagrams.contains(r)) {
                missing.add(r);
            }
        }

        System.out.println("\n--- RUTAS ACTIVAS QUE NO EXISTEN EN EL ARCHIVO DE DATAGRAMAS ---");
        missing.sort((a, b) -> {
            try {
                return Integer.compare(Integer.parseInt(a), Integer.parseInt(b));
            } catch (Exception e) {
                return a.compareTo(b);
            }
        });
        for (String m : missing) {
            System.out.println("- " + m);
        }
    }
}