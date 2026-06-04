package co.sitm.velocityProcessor;

import co.sitm.model.RouteMonthKey;
import co.sitm.util.GeoConstants;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.*;

public class RouteVelocityProcessor {

    private final String csvPath;
    private final String routesPath;
    private final Map<Integer, String> routeNames = new HashMap<>();

    private final Map<RouteMonthKey, double[]> monthlyAggregation = new HashMap<>();
    private final Map<Integer, double[]>       routeAggregation   = new HashMap<>();
    private final Map<Integer, double[]>       lastState          = new HashMap<>();

    // Indices fijos segun diccionario de datos
    private static final int COL_LAT      = 4;
    private static final int COL_LON      = 5;
    private static final int COL_LINE     = 7;
    private static final int COL_DATE     = 10;
    private static final int COL_BUS      = 11;

    // Cache para evitar re-parseos de fechas identicas
    private String lastDateStr = null;
    private long   lastTsMs    = 0L;
    private String lastYearMonth = null;

    private static final Map<String, Integer> MONTH_MAP = new HashMap<>(24);
    static {
        String[] en = {"JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"};
        String[] es = {"ENE", "FEB", "MAR", "ABR", "MAY", "JUN", "JUL", "AGO", "SEP", "OCT", "NOV", "DIC"};
        for (int i = 0; i < 12; i++) {
            MONTH_MAP.put(en[i], i + 1);
            MONTH_MAP.put(es[i], i + 1);
        }
    }

    public RouteVelocityProcessor(String csvPath, String routesPath) {
        this.csvPath = csvPath;
        this.routesPath = routesPath;
    }

    public void run() throws Exception {
        System.out.println("==============================================");
        System.out.println(" SITM-MIO - Procesador de Velocidades Promedio por Ruta");
        System.out.println("==============================================");
        
        if (routesPath != null) loadActiveRoutes();

        long t0 = System.currentTimeMillis();
        long linesRead = 0;
        long processed = 0;
        long errorLines = 0;

        try (BufferedReader br = new BufferedReader(
                new InputStreamReader(new FileInputStream(csvPath), StandardCharsets.UTF_8), 8 * 1024 * 1024)) {

            String line;
            while ((line = br.readLine()) != null) {
                linesRead++;
                if (line.isEmpty()) continue;

                // Optimizacion: split limitado solo a las columnas necesarias
                String[] cols = line.split(",", 13);
                if (cols.length < 12) continue;

                try {
                    // Limpieza rápida de comillas y parseo
                    int lineId = Integer.parseInt(cols[COL_LINE].replace("\"", ""));
                    int busId  = Integer.parseInt(cols[COL_BUS].replace("\"", ""));
                    long latRaw = Long.parseLong(cols[COL_LAT]);
                    long lonRaw = Long.parseLong(cols[COL_LON]);
                    String dateStr = cols[COL_DATE];

                    if (latRaw == -1 || lonRaw == -1) continue;

                    double lat = latRaw / GeoConstants.COORD_SCALE;
                    double lon = lonRaw / GeoConstants.COORD_SCALE;

                    long tsMs;
                    String yearMonth;
                    if (dateStr.equals(lastDateStr)) {
                        tsMs = lastTsMs;
                        yearMonth = lastYearMonth;
                    } else {
                        tsMs = parseEpochMs(dateStr);
                        if (tsMs == 0) { errorLines++; continue; }
                        yearMonth = getYearMonth(dateStr, tsMs);
                        lastDateStr = dateStr;
                        lastTsMs = tsMs;
                        lastYearMonth = yearMonth;
                    }

                    double[] prev = lastState.get(busId);
                    if (prev != null) {
                        long dtMs = tsMs - (long) prev[2];
                        if (dtMs > 0 && dtMs <= GeoConstants.MAX_DT_MS && lineId == (int) prev[3]) {
                            double dy = (lat - prev[0]) * GeoConstants.LAT_TO_M;
                            double dx = (lon - prev[1]) * GeoConstants.LON_TO_M;
                            double dSq = dy * dy + dx * dx;

                            if (dSq >= GeoConstants.THRESHOLD_SQ) {
                                double v = Math.sqrt(dSq) / (dtMs / 1000.0);
                                if (v <= GeoConstants.MAX_SPEED_MS) {
                                    // Agregacion Mensual
                                    RouteMonthKey key = new RouteMonthKey(lineId, yearMonth);
                                    double[] mAcc = monthlyAggregation.computeIfAbsent(key, k -> new double[2]);
                                    mAcc[0] += v; mAcc[1] += 1.0;

                                    // Agregacion Global
                                    double[] rAcc = routeAggregation.computeIfAbsent(lineId, k -> new double[2]);
                                    rAcc[0] += v; rAcc[1] += 1.0;
                                    processed++;
                                }
                            }
                        }
                    }

                    double[] state = lastState.computeIfAbsent(busId, k -> new double[4]);
                    state[0] = lat; state[1] = lon; state[2] = tsMs; state[3] = lineId;

                } catch (Exception e) {
                    errorLines++;
                }

                if (linesRead % 5_000_000 == 0) {
                    System.out.printf("[MONO] %,10d lineas - %d ms%n", linesRead, System.currentTimeMillis() - t0);
                }
            }
        }

        System.out.printf("[MONO] OK: %,d lineas | ERRORES: %,d | TIEMPO: %d ms%n", 
                linesRead, errorLines, System.currentTimeMillis() - t0);

        exportResults();
        startQueryCLI();
    }

    private void exportResults() throws IOException {
        File outDir = new File("outputs");
        if (!outDir.exists()) outDir.mkdir();

        // Reporte Global
        try (PrintWriter pw = new PrintWriter(new FileWriter("outputs/velocidad_global_rutas.csv"))) {
            pw.println("lineId,shortName,velocidad_kmh,segmentos");
            List<Integer> ids = new ArrayList<>(routeAggregation.keySet());
            Collections.sort(ids);
            for (Integer id : ids) {
                double[] val = routeAggregation.get(id);
                double avg = (val[0] / val[1]) * 3.6;
                String name = routeNames.getOrDefault(id, "ID " + id);
                pw.printf("%d,%s,%.4f,%.0f%n", id, name, avg, val[1]);
            }
        }

        // Reporte Mensual
        try (PrintWriter pw = new PrintWriter(new FileWriter("outputs/velocidad_mensual_rutas.csv"))) {
            pw.println("lineId,shortName,mes,velocidad_kmh,segmentos");
            List<RouteMonthKey> keys = new ArrayList<>(monthlyAggregation.keySet());
            keys.sort(Comparator.comparingInt((RouteMonthKey k) -> k.lineId).thenComparing(k -> k.yearMonth));
            for (RouteMonthKey key : keys) {
                double[] val = monthlyAggregation.get(key);
                double avg = (val[0] / val[1]) * 3.6;
                String name = routeNames.getOrDefault(key.lineId, "ID " + key.lineId);
                pw.printf("%d,%s,%s,%.4f,%.0f%n", key.lineId, name, key.yearMonth, avg, val[1]);
            }
        }

        exportMatrixCSV();
        System.out.println("[MONO] Reportes generados en carpeta /outputs");
    }

    private void exportMatrixCSV() throws IOException {
        Set<String> allMonths = new TreeSet<>();
        for (RouteMonthKey key : monthlyAggregation.keySet()) {
            allMonths.add(key.yearMonth);
        }

        List<String> sortedMonths = new ArrayList<>(allMonths);

        try (PrintWriter pw = new PrintWriter(new FileWriter("outputs/matriz_velocidad_rutas_meses.csv"))) {
            // Header
            pw.print("lineId,shortName");
            for (String month : sortedMonths) {
                pw.print("," + month);
            }
            pw.println();

            // Rows
            List<Integer> ids = new ArrayList<>(routeAggregation.keySet());
            Collections.sort(ids);
            for (Integer id : ids) {
                String name = routeNames.getOrDefault(id, "ID " + id);
                pw.print(id + "," + name);
                for (String month : sortedMonths) {
                    RouteMonthKey key = new RouteMonthKey(id, month);
                    double[] val = monthlyAggregation.get(key);
                    if (val != null) {
                        double avg = (val[0] / val[1]) * 3.6;
                        pw.printf(",%.4f", avg);
                    } else {
                        pw.print(",");
                    }
                }
                pw.println();
            }
        }
        System.out.println("[MONO] Matriz de rutas vs meses generada: outputs/matriz_velocidad_rutas_meses.csv");
    }

    private void startQueryCLI() {
        System.out.println("\n--- MODO CONSULTA INTERACTIVA ---");
        System.out.println("Escriba 'salir' para terminar.");
        
        Scanner sc = new Scanner(System.in);
        while (true) {
            System.out.print("\nIngrese nombre de ruta (ej: T31) o ID: ");
            String input = sc.nextLine().trim();
            if (input.equalsIgnoreCase("salir")) break;

            if (input.isEmpty()) continue;

            Integer lineId = null;
            try {
                lineId = Integer.parseInt(input);
            } catch (NumberFormatException e) {
                // Buscar por nombre
                for (Map.Entry<Integer, String> entry : routeNames.entrySet()) {
                    if (entry.getValue().equalsIgnoreCase(input)) {
                        lineId = entry.getKey();
                        break;
                    }
                }
            }

            if (lineId == null) {
                System.out.println("Ruta no encontrada.");
                continue;
            }

            final int finalLineId = lineId;
            if (!routeAggregation.containsKey(finalLineId) && 
                monthlyAggregation.keySet().stream().noneMatch(k -> k.lineId == finalLineId)) {
                System.out.println("No hay datos para esta ruta.");
                continue;
            }

            String name = routeNames.getOrDefault(finalLineId, "ID " + finalLineId);
            double[] global = routeAggregation.get(finalLineId);
            if (global != null) {
                System.out.printf("Ruta: %s (ID: %d) | Velocidad Global: %.2f km/h (%d segmentos)%n", 
                        name, finalLineId, (global[0]/global[1])*3.6, (int)global[1]);
            }

            System.out.print("Ingrese mes (YYYY-MM) o 'todos' para ver desglose mensual: ");
            String mesInput = sc.nextLine().trim();
            if (mesInput.equalsIgnoreCase("todos")) {
                final int finalId = lineId;
                monthlyAggregation.keySet().stream()
                        .filter(k -> k.lineId == finalId)
                        .sorted(Comparator.comparing(k -> k.yearMonth))
                        .forEach(k -> {
                            double[] v = monthlyAggregation.get(k);
                            System.out.printf("  - %s: %.2f km/h (%d segmentos)%n", k.yearMonth, (v[0]/v[1])*3.6, (int)v[1]);
                        });
            } else if (!mesInput.isEmpty()) {
                RouteMonthKey key = new RouteMonthKey(lineId, mesInput);
                double[] val = monthlyAggregation.get(key);
                if (val != null) {
                    System.out.printf("  - %s: %.2f km/h (%d segmentos)%n", mesInput, (val[0]/val[1])*3.6, (int)val[1]);
                } else {
                    System.out.println("Sin datos para el mes " + mesInput);
                }
            }
        }
    }

    private void loadActiveRoutes() {
        try (BufferedReader br = new BufferedReader(new FileReader(routesPath))) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null) {
                String[] parts = line.split(",");
                if (parts.length >= 3) {
                    try {
                        int id = Integer.parseInt(parts[0].replace("\"", ""));
                        routeNames.put(id, parts[2].replace("\"", ""));
                    } catch (Exception ignored) {}
                }
            }
        } catch (Exception e) {
            System.err.println("Error cargando rutas: " + e.getMessage());
        }
    }

    private String getYearMonth(String s, long ts) {
        if (s.length() >= 7 && s.charAt(4) == '-') return s.substring(0, 7);
        Calendar cal = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
        cal.setTimeInMillis(ts);
        return String.format("%04d-%02d", cal.get(Calendar.YEAR), cal.get(Calendar.MONTH) + 1);
    }

    private long parseEpochMs(String s) {
        try {
            if (s.length() >= 19 && s.charAt(4) == '-') {
                return LocalDateTime.of(Integer.parseInt(s, 0, 4, 10), Integer.parseInt(s, 5, 7, 10),
                        Integer.parseInt(s, 8, 10, 10), Integer.parseInt(s, 11, 13, 10),
                        Integer.parseInt(s, 14, 16, 10), Integer.parseInt(s, 17, 19, 10))
                        .toInstant(ZoneOffset.UTC).toEpochMilli();
            }
            if (s.contains("-") && (s.endsWith("AM") || s.endsWith("PM"))) {
                int day = Integer.parseInt(s.substring(0, 2));
                int month = MONTH_MAP.getOrDefault(s.substring(3, 6).toUpperCase(), 1);
                int year = 2000 + Integer.parseInt(s.substring(7, 9));
                int hour = Integer.parseInt(s.substring(10, 12));
                int min = Integer.parseInt(s.substring(13, 15));
                int sec = Integer.parseInt(s.substring(16, 18));
                if (s.endsWith("PM") && hour < 12) hour += 12;
                if (s.endsWith("AM") && hour == 12) hour = 0;
                return LocalDateTime.of(year, month, day, hour, min, sec).toInstant(ZoneOffset.UTC).toEpochMilli();
            }
        } catch (Exception ignored) {}
        return 0L;
    }
}