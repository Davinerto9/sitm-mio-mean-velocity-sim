package co.sitm.master.viz;

import MIO.GeoPoint;
import MIO.PointBatch;
import co.sitm.master.TrajectoryQueueServant;
import co.sitm.util.ByteEfficientParser;
import co.sitm.util.GeoConstants;

import java.io.BufferedInputStream;
import java.io.FileInputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * PRODUCTOR del patrón Asynchronous Queuing.
 *
 * Escanea el CSV de datagramas buscando registros de una ruta específica
 * dentro de una ventana temporal, valida coherencia GPS y encola lotes
 * de GeoPoint en TrajectoryQueueServant para que el visualizador los consuma.
 *
 * Corre en un hilo de fondo (daemon) lanzado por MasterCoordinatorI;
 * no bloquea ni la velocidad de cálculo ni el hilo Ice del maestro.
 */
public class VizScanner implements Runnable {

    // Geocerca del área operativa del SITM-MIO (Cali)
    private static final double LAT_MIN = 3.2,  LAT_MAX = 3.6;
    private static final double LON_MIN = -76.7, LON_MAX = -76.3;
    // Decimación: no enviar dos puntos del mismo bus a menos de 45 s
    private static final long   MIN_DT_MS    = 45_000L;
    // Coincide con GeoConstants.MAX_SPEED_KMH = 120
    private static final float  MAX_SPEED_MS = GeoConstants.MAX_SPEED_KMH / 3.6f;

    private static final int BATCH_SIZE = 500;

    private final String queryId;
    private final String csvPath;
    private final int    lineId;
    private final long   fromTs;   // 0 = sin filtro
    private final long   toTs;     // 0 = sin filtro
    private final TrajectoryQueueServant queue;

    public VizScanner(String queryId, String csvPath,
                      int lineId, long fromTs, long toTs,
                      TrajectoryQueueServant queue) {
        this.queryId = queryId;
        this.csvPath = csvPath;
        this.lineId  = lineId;
        this.fromTs  = fromTs;
        this.toTs    = toTs;
        this.queue   = queue;
    }

    @Override
    public void run() {
        long t0 = System.currentTimeMillis();
        int  total = 0;
        int  seq   = 0;

        // Último punto visto por busId: para decimación y filtro de outliers
        Map<Integer, GeoPoint> lastKept = new HashMap<>();
        List<GeoPoint> buffer = new ArrayList<>(BATCH_SIZE);

        try (FileInputStream fis = new FileInputStream(csvPath);
             BufferedInputStream bis = new BufferedInputStream(fis, 8 * 1024 * 1024)) {

            // Leer línea a línea con un byte[] interno para reutilizar ByteEfficientParser
            // (misma lógica que WorkerTask, pero sólo para GPS, sin SortBuffer)
            int b;
            byte[] lineBuf = new byte[256];
            int lineLen = 0;

            while ((b = bis.read()) != -1) {
                if (b == '\n') {
                    if (lineLen > 0) {
                        GeoPoint p = parseLine(lineBuf, lineLen, lastKept);
                        if (p != null) {
                            buffer.add(p);
                            lastKept.put(p.busId, p);
                            total++;
                            if (buffer.size() >= BATCH_SIZE) {
                                enqueue(buffer, seq++);
                                buffer.clear();
                            }
                        }
                    }
                    lineLen = 0;
                } else if (b != '\r') {
                    if (lineLen < lineBuf.length) lineBuf[lineLen++] = (byte) b;
                }
            }
            // línea final sin \n
            if (lineLen > 0) {
                GeoPoint p = parseLine(lineBuf, lineLen, lastKept);
                if (p != null) { buffer.add(p); total++; }
            }
            if (!buffer.isEmpty()) enqueue(buffer, seq);

        } catch (Exception e) {
            System.err.println("[VizScanner " + queryId.substring(0, 8) + "] error: " + e.getMessage());
        } finally {
            queue.finish(queryId);
            System.out.printf("[VizScanner] query %s lineId=%d → %,d pts en %d ms%n",
                    queryId.substring(0, 8), lineId,
                    total, System.currentTimeMillis() - t0);
        }
    }

    // ── parsing ──────────────────────────────────────────────────────────

    private GeoPoint parseLine(byte[] b, int len, Map<Integer, GeoPoint> lastKept) {
        // Localizar las 12 comas necesarias igual que WorkerTask.processLine()
        int c4=-1,c5=-1,c6=-1,c7=-1,c8=-1,c10=-1,c11=-1;
        int count = 0;
        for (int i = 0; i < len; i++) {
            if (b[i] == ',') {
                count++;
                switch (count) {
                    case 4:  c4  = i; break;
                    case 5:  c5  = i; break;
                    case 6:  c6  = i; break;
                    case 7:  c7  = i; break;
                    case 8:  c8  = i; break;
                    case 10: c10 = i; break;
                    case 11: c11 = i; break;
                }
            }
        }
        if (count < 11 || c4<0 || c5<0 || c7<0 || c8<0 || c10<0 || c11<0) return null;

        try {
            // Filtro barato primero: ruta
            int lId = 0;
            for (int i = c7+1; i < c8; i++) lId = lId*10 + (b[i]-48);
            if (lId != lineId) return null;

            // Timestamp
            long ts = ByteEfficientParser.parseTimestampEpoch(b, c10+1);
            if (fromTs > 0 && ts < fromTs) return null;
            if (toTs   > 0 && ts > toTs)   return null;

            // Coordenadas (entero raw / 1e7)
            long latR = 0; for (int i = c4+1; i < c5; i++) latR = latR*10 + (b[i]-48);
            long lonR = 0; for (int i = c5+1; i < c6; i++) lonR = lonR*10 + (b[i]-48);

            double lat = latR * GeoConstants.INV_COORD_SCALE;
            double lon = lonR * GeoConstants.INV_COORD_SCALE;

            // Geocerca
            if (lat < LAT_MIN || lat > LAT_MAX || lon < LON_MIN || lon > LON_MAX) return null;

            int bId = 0; for (int i = c11+1; i < len; i++) {
                byte v = b[i];
                if (v >= '0' && v <= '9') bId = bId*10 + (v-48);
            }

            // Decimación + filtro outlier GPS
            GeoPoint prev = lastKept.get(bId);
            if (prev != null) {
                long   dtMs  = Math.abs(ts - prev.ts);
                double dy    = (lat - prev.lat) * GeoConstants.LAT_TO_M;
                double dx    = (lon - prev.lon) * GeoConstants.LON_TO_M;
                double dist  = Math.sqrt(dy*dy + dx*dx);
                if (dtMs < MIN_DT_MS && dist < 20.0) return null;          // muy cerca
                if (dtMs > 0 && dist / (dtMs * 0.001f) > MAX_SPEED_MS) return null; // outlier
            }

            return new GeoPoint(ts, lat, lon, bId);

        } catch (Exception ignored) {
            return null;
        }
    }

    private void enqueue(List<GeoPoint> pts, int seq) {
        // Llamada sincrónica: back-pressure natural si el consumidor va lento
        queue.enqueue(new PointBatch(queryId, seq, false,
                pts.toArray(new GeoPoint[0])), null);
    }
}
