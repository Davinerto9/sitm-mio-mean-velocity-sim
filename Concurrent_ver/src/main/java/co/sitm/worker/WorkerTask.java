package co.sitm.worker;

import co.sitm.model.RouteMonthKey;
import co.sitm.util.GeoConstants;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.*;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;

/**
 * PATRÓN BROKER + MASTER-WORKER — versión optimizada
 *
 * Optimizaciones aplicadas:
 *  1. Parseo manual de fecha — elimina SimpleDateFormat y objetos Date
 *  2. Caché de último timestamp — evita re-parsear fechas repetidas
 *  3. Reutilización de double[] en lastState — elimina new double[] por línea
 *
 * Señal de fin: línea centinela "##EOF##"
 * RAM: O(buses_asignados) — solo guarda lastState, no líneas.
 */
public class WorkerTask implements Callable<Map<RouteMonthKey, double[]>> {

    public static final String EOF_SIGNAL = "##EOF##";

    private static final int COL_LATITUDE      = 4;
    private static final int COL_LONGITUDE     = 5;
    private static final int COL_LINE_ID       = 7;
    private static final int COL_DATAGRAM_DATE = 10;
    private static final int COL_BUS_ID        = 11;

    private final int                               workerId;
    private final ArrayBlockingQueue<List<String>> queue;
    private final Set<Integer>                      activeRoutes;

    private final Map<RouteMonthKey, double[]> aggregation = new HashMap<>();
    private final Map<Integer, double[]>       lastState   = new HashMap<>();

    private String lastDateStr = null;
    private long   lastTsMs    = 0L;
    private String lastYearMonth = null;

    public WorkerTask(int workerId, ArrayBlockingQueue<List<String>> queue, Set<Integer> activeRoutes) {
        this.workerId     = workerId;
        this.queue        = queue;
        this.activeRoutes = activeRoutes;
    }

    @Override
    public Map<RouteMonthKey, double[]> call() {
        long processed = 0;
        long tStart    = System.currentTimeMillis();

        while (true) {
            try {
                List<String> batch = queue.take();
                if (batch.size() == 1 && EOF_SIGNAL.equals(batch.get(0))) break;

                for (String line : batch) {
                    if (line.isBlank()) continue;
                    String[] cols = line.split(",", 13);
                    if (cols.length < 12) continue;

                    try {
                        // Limpieza mínima para velocidad
                        String lineRaw = cols[COL_LINE_ID];
                        int lineId = Integer.parseInt(lineRaw.replace("\"", "").trim());
                        
                        // Respetar el filtro del Master
                        if (activeRoutes != null && !activeRoutes.contains(lineId)) continue;

                        int busId = Integer.parseInt(cols[COL_BUS_ID].replace("\"", "").trim());
                        long latRaw = Long.parseLong(cols[COL_LATITUDE]);
                        long lonRaw = Long.parseLong(cols[COL_LONGITUDE]);
                        String dateStr = cols[COL_DATAGRAM_DATE].replace("\"", "").trim();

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
                            yearMonth = dateStr.substring(0, 7);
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
                                        RouteMonthKey key = new RouteMonthKey(lineId, yearMonth);
                                        double[] acc = aggregation.computeIfAbsent(key, k -> new double[]{0.0, 0.0});
                                        acc[0] += v;
                                        acc[1] += 1.0;
                                        processed++;
                                    }
                                }
                            }
                        }
                        double[] state = lastState.computeIfAbsent(busId, k -> new double[4]);
                        state[0] = lat; state[1] = lon; state[2] = (double) tsMs; state[3] = (double) lineId;
                    } catch (Exception ignored) {}
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        System.out.printf("[Worker-%d] Segmentos: %,12d | Tiempo: %,d ms%n", workerId, processed, System.currentTimeMillis() - tStart);
        return aggregation;
    }

    private static long parseEpochMs(String s) {
        // "2019-05-27 20:14:43"
        try {
            int year  = Integer.parseInt(s.substring(0, 4));
            int month = Integer.parseInt(s.substring(5, 7));
            int day   = Integer.parseInt(s.substring(8, 10));
            int hour  = Integer.parseInt(s.substring(11, 13));
            int min   = Integer.parseInt(s.substring(14, 16));
            int sec   = Integer.parseInt(s.substring(17, 19));
            return LocalDateTime.of(year, month, day, hour, min, sec).toInstant(ZoneOffset.UTC).toEpochMilli();
        } catch (Exception e) { return 0L; }
    }
}