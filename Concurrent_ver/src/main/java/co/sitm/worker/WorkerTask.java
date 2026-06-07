package co.sitm.worker;

import co.sitm.model.RouteMonthKey;
import co.sitm.util.GeoConstants;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.*;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;

/**
 * PATRÓN BROKER + MASTER-WORKER — versión ULTRA-optimizada
 *
 * Optimizaciones aplicadas:
 *  1. Eliminación de split(",") — usa búsqueda manual de comas.
 *  2. Parseo numérico rápido directo desde String.
 *  3. Comparación de fechas con regionMatches para evitar Strings.
 *  4. Pre-dimensionamiento de HashMaps para evitar rehash.
 */
public class WorkerTask implements Callable<Map<RouteMonthKey, double[]>> {

    public static final String EOF_SIGNAL = "##EOF##";

    private final int                               workerId;
    private final ArrayBlockingQueue<List<String>> queue;
    private final Set<Integer>                      activeRoutes;

    // Pre-dimensionar mapas para reducir presión del GC
    private final Map<RouteMonthKey, double[]> aggregation = new HashMap<>(4096);
    private final Map<Integer, double[]>       lastState   = new HashMap<>(10000);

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
        int[] commaOffsets = new int[14];

        while (true) {
            try {
                List<String> batch = queue.take();
                if (batch.size() == 1 && EOF_SIGNAL.equals(batch.get(0))) break;

                for (String line : batch) {
                    if (line.isEmpty()) continue;
                    
                    int len = line.length();
                    int cCount = 0;
                    commaOffsets[0] = -1;
                    for (int i = 0; i < len && cCount < 13; i++) {
                        if (line.charAt(i) == ',') {
                            commaOffsets[++cCount] = i;
                        }
                    }
                    if (cCount < 11) continue;
                    commaOffsets[cCount + 1] = len;

                    try {
                        int lineId = parseFastInt(line, commaOffsets[7] + 1, commaOffsets[8]);
                        if (activeRoutes != null && !activeRoutes.contains(lineId)) continue;

                        int busId   = parseFastInt(line, commaOffsets[11] + 1, len);
                        long latRaw = parseFastLong(line, commaOffsets[4] + 1, commaOffsets[5]);
                        long lonRaw = parseFastLong(line, commaOffsets[5] + 1, commaOffsets[6]);
                        
                        int dStart = commaOffsets[10] + 1;
                        int dEnd   = commaOffsets[11];

                        if (latRaw == -1 || lonRaw == -1) continue;
                        double lat = latRaw / GeoConstants.COORD_SCALE;
                        double lon = lonRaw / GeoConstants.COORD_SCALE;

                        long tsMs;
                        String yearMonth;
                        
                        if (lastDateStr != null && lastDateStr.length() == (dEnd - dStart) 
                            && line.regionMatches(dStart, lastDateStr, 0, lastDateStr.length())) {
                            tsMs = lastTsMs;
                            yearMonth = lastYearMonth;
                        } else {
                            String dateStr = line.substring(dStart, dEnd).replace("\"", "").trim();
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

    private static int parseFastInt(String s, int start, int end) {
        int res = 0;
        boolean neg = false;
        int i = start;
        while (i < end && (s.charAt(i) == ' ' || s.charAt(i) == '"')) i++;
        if (i < end && s.charAt(i) == '-') { neg = true; i++; }
        while (i < end && s.charAt(i) >= '0' && s.charAt(i) <= '9') {
            res = res * 10 + (s.charAt(i) - '0');
            i++;
        }
        return neg ? -res : res;
    }

    private static long parseFastLong(String s, int start, int end) {
        long res = 0;
        boolean neg = false;
        int i = start;
        while (i < end && (s.charAt(i) == ' ' || s.charAt(i) == '"')) i++;
        if (i < end && s.charAt(i) == '-') { neg = true; i++; }
        while (i < end && s.charAt(i) >= '0' && s.charAt(i) <= '9') {
            res = res * 10 + (s.charAt(i) - '0');
            i++;
        }
        return neg ? -res : res;
    }

    private static long parseEpochMs(String s) {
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