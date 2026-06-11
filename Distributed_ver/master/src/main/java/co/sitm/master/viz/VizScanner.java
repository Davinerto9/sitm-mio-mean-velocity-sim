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


public class VizScanner implements Runnable {

    private static final double LAT_MIN = 3.2,  LAT_MAX = 3.6;
    private static final double LON_MIN = -76.7, LON_MAX = -76.3;
    private static final long   MIN_DT_MS    = 45_000L;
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

        Map<Integer, GeoPoint> lastKept = new HashMap<>();
        List<GeoPoint> buffer = new ArrayList<>(BATCH_SIZE);

        try (FileInputStream fis = new FileInputStream(csvPath);
             BufferedInputStream bis = new BufferedInputStream(fis, 8 * 1024 * 1024)) {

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

    private GeoPoint parseLine(byte[] b, int len, Map<Integer, GeoPoint> lastKept) {
        // Encontrar las posiciones de las comas para extraer columnas
        int[] commaPos = new int[15];
        int commaCount = 0;
        for (int i = 0; i < len && commaCount < 15; i++) {
            if (b[i] == ',') commaPos[commaCount++] = i;
        }
        
        if (commaCount < 11) return null;

        try {
            // Col 7: lineId (puede tener comillas)
            int c7Start = commaPos[6] + 1;
            int c7End = commaPos[7];
            int lId = parseMaybeQuotedInt(b, c7Start, c7End);
            if (lId != lineId) return null;

            // Col 10: timestamp (formato yyyy-MM-dd HH:mm:ss)
            int c10Start = commaPos[9] + 1;
            long ts = ByteEfficientParser.parseTimestampEpoch(b, c10Start);
            if (fromTs > 0 && ts < fromTs) return null;
            if (toTs   > 0 && ts > toTs)   return null;

            // Col 4 y 5: Latitud y Longitud (formato escalado long)
            int c4Start = commaPos[3] + 1;
            int c4End = commaPos[4];
            int c5Start = commaPos[4] + 1;
            int c5End = commaPos[5];
            
            long latR = parseMaybeQuotedLong(b, c4Start, c4End);
            long lonR = parseMaybeQuotedLong(b, c5Start, c5End);

            if (latR == -1 || lonR == -1) return null;

            double lat = latR * GeoConstants.INV_COORD_SCALE;
            double lon = lonR * GeoConstants.INV_COORD_SCALE;

            if (lat < LAT_MIN || lat > LAT_MAX || lon < LON_MIN || lon > LON_MAX) return null;

            // Col 11: busId
            int c11Start = commaPos[10] + 1;
            int c11End = (commaCount > 11) ? commaPos[11] : len;
            int bId = parseMaybeQuotedInt(b, c11Start, c11End);

            GeoPoint prev = lastKept.get(bId);
            if (prev != null) {
                long   dtMs  = Math.abs(ts - prev.ts);
                double dy    = (lat - prev.lat) * GeoConstants.LAT_TO_M;
                double dx    = (lon - prev.lon) * GeoConstants.LON_TO_M;
                double dist  = Math.sqrt(dy*dy + dx*dx);
                // Si es el mismo punto o muy cercano en el tiempo, descartar duplicados
                if (dtMs < 1000 && dist < 5.0) return null;
                // Si la velocidad es absurda (> 150 km/h), descartar outlier
                if (dtMs > 0 && (dist / (dtMs * 0.001)) > (150.0 / 3.6)) return null;
            }

            return new GeoPoint(ts, lat, lon, bId);

        } catch (Exception ignored) {
            return null;
        }
    }

    private int parseMaybeQuotedInt(byte[] b, int s, int e) {
        int val = 0;
        boolean found = false;
        for (int i = s; i < e; i++) {
            byte v = b[i];
            if (v >= '0' && v <= '9') {
                val = val * 10 + (v - '0');
                found = true;
            } else if (v == '"' && found) break;
        }
        return found ? val : -1;
    }

    private long parseMaybeQuotedLong(byte[] b, int s, int e) {
        long val = 0;
        boolean found = false;
        for (int i = s; i < e; i++) {
            byte v = b[i];
            if (v >= '0' && v <= '9') {
                val = val * 10 + (v - '0');
                found = true;
            } else if (v == '"' && found) break;
        }
        return found ? val : -1;
    }

    private void enqueue(List<GeoPoint> pts, int seq) {
        queue.enqueue(new PointBatch(queryId, seq, false,
                pts.toArray(new GeoPoint[0])), null);
    }
}
