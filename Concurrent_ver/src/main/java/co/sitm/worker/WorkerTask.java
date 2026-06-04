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

    private final int                        workerId;
    private final ArrayBlockingQueue<String> queue;
    private final Set<Integer>               activeRoutes;

    private final Map<RouteMonthKey, double[]> aggregation = new HashMap<>();
    // Estado por bus: {lat, lon, timestampMs, lineId} — se REUTILIZA el array
    private final Map<Integer, double[]>       lastState   = new HashMap<>();

    // ── Optimización 2: caché de último timestamp parseado ───────────────────
    // En datagramas reales muchos buses comparten el mismo segundo exacto.
    // Evita parsear la misma fecha decenas de veces por lote.
    private String lastDateStr = null;
    private long   lastTsMs    = 0L;
    private String lastYearMonth = null;

    public WorkerTask(int workerId, ArrayBlockingQueue<String> queue, Set<Integer> activeRoutes) {
        this.workerId     = workerId;
        this.queue        = queue;
        this.activeRoutes = activeRoutes;
    }

    // ── Optimización 1: parseo manual de fecha ───────────────────────────────
    // Formato esperado: "2019-05-27 20:14:43"
    //                    0123456789012345678
    // Integer.parseInt(s, start, end, radix) — Java 9+ — cero objetos intermedios.
    private static long parseEpochMs(String s) {
        int year  = Integer.parseInt(s,  0,  4, 10);
        int month = Integer.parseInt(s,  5,  7, 10);
        int day   = Integer.parseInt(s,  8, 10, 10);
        int hour  = Integer.parseInt(s, 11, 13, 10);
        int min   = Integer.parseInt(s, 14, 16, 10);
        int sec   = Integer.parseInt(s, 17, 19, 10);
        // LocalDateTime es ligero y no requiere parseo de texto
        return LocalDateTime.of(year, month, day, hour, min, sec)
                .toInstant(ZoneOffset.UTC)
                .toEpochMilli();
    }

    @Override
    public Map<RouteMonthKey, double[]> call() {

        long processed = 0;
        long tStart    = System.currentTimeMillis();

        while (true) {
            try {
                String line = queue.take(); // bloquea si la cola está vacía

                if (EOF_SIGNAL.equals(line)) break;
                if (line.isBlank()) continue;

                String[] cols = line.split(",", 13);
                if (cols.length < 12) continue;

                try {
                    int    busId   = Integer.parseInt(cols[COL_BUS_ID].trim());
                    int    lineId  = Integer.parseInt(cols[COL_LINE_ID].trim());

                    // Filtro 1: ruta activa/asignada
                    if (activeRoutes != null) {
                        if (!activeRoutes.contains(lineId)) continue;
                    } else if (lineId == -1) {
                        continue;
                    }

                    long   latRaw  = Long.parseLong(cols[COL_LATITUDE].trim());
                    long   lonRaw  = Long.parseLong(cols[COL_LONGITUDE].trim());
                    String dateStr = cols[COL_DATAGRAM_DATE].trim();

                    // Filtro 2: coordenadas válidas
                    if (latRaw == -1 || lonRaw == -1) continue;

                    double lat = latRaw / GeoConstants.COORD_SCALE;
                    double lon = lonRaw / GeoConstants.COORD_SCALE;

                    // ── Optimización 2: caché de timestamp ──────────────────
                    // Si el dateStr cambió, parseamos; si no, reutilizamos.
                    long   tsMs;
                    String yearMonth;
                    if (dateStr.equals(lastDateStr)) {
                        tsMs      = lastTsMs;
                        yearMonth = lastYearMonth;
                    } else {
                        tsMs         = parseEpochMs(dateStr);
                        yearMonth    = dateStr.substring(0, 7); // "2019-05"
                        lastDateStr  = dateStr;
                        lastTsMs     = tsMs;
                        lastYearMonth = yearMonth;
                    }

                    // Ventana deslizante por bus
                    double[] prev = lastState.get(busId);

                    if (prev != null) {
                        long dtMs     = tsMs - (long) prev[2];
                        int  prevLine = (int)  prev[3];

                        if (dtMs > 0 && dtMs <= GeoConstants.MAX_DT_MS
                                && lineId == prevLine) {

                            double dy  = (lat - prev[0]) * GeoConstants.LAT_TO_M;
                            double dx  = (lon - prev[1]) * GeoConstants.LON_TO_M;
                            double dSq = dy * dy + dx * dx;

                            // Filtro d² — evita sqrt si el bus está quieto
                            if (dSq >= GeoConstants.THRESHOLD_SQ) {
                                double d = Math.sqrt(dSq);
                                double v = d / (dtMs / 1000.0);

                                // Filtro anomalía GPS
                                if (v <= GeoConstants.MAX_SPEED_MS) {
                                    RouteMonthKey key =
                                            new RouteMonthKey(lineId, yearMonth);
                                    double[] acc = aggregation
                                            .computeIfAbsent(key,
                                                    k -> new double[]{0.0, 0.0});
                                    acc[0] += v;
                                    acc[1] += 1.0;
                                    processed++;
                                }
                            }
                        }
                    }

                    // ── Optimización 3: reutilizar el double[] ───────────────
                    // En lugar de new double[]{...} cada vez, actualizamos
                    // el array existente en el mapa. Cero presión sobre el GC.
                    double[] state = lastState.computeIfAbsent(busId, k -> new double[4]);
                    state[0] = lat;
                    state[1] = lon;
                    state[2] = (double) tsMs;
                    state[3] = (double) lineId;

                } catch (Exception ignored) {}

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        System.out.printf("[Worker-%d] Segmentos validos: %,15d | Tiempo: %,10d ms%n",
                workerId, processed, System.currentTimeMillis() - tStart);
        return aggregation;
    }
}