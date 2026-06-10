package co.sitm.worker;

import co.sitm.model.RouteMonthKey;
import co.sitm.util.FastCsvParser;
import co.sitm.util.GeoConstants;
import co.sitm.util.SortBuffer;
import co.sitm.velocity.SegmentCalculator;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

public class VelocityWorker implements Runnable {
    private final BlockingQueue<byte[]> chunkQueue;
    private final Set<Integer> activeRoutes;
    private final Map<RouteMonthKey, double[]> localAggregation = new HashMap<>(4096);
    private final SortBuffer sortBuffer = new SortBuffer(100);
    private final AtomicLong totalBytesProcessed;
    private final AtomicLong totalLinesProcessed;

    public VelocityWorker(BlockingQueue<byte[]> queue, Set<Integer> activeRoutes, AtomicLong bytesCounter, AtomicLong linesCounter) {
        this.chunkQueue = queue;
        this.activeRoutes = activeRoutes;
        this.totalBytesProcessed = bytesCounter;
        this.totalLinesProcessed = linesCounter;
    }

    @Override
    public void run() {
        try {
            while (true) {
                byte[] chunk = chunkQueue.take();
                if (chunk.length == 0) break; // EOF signal

                processChunk(chunk);
                totalBytesProcessed.addAndGet(chunk.length);
            }
            flushSortBuffer();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void processChunk(byte[] chunk) {
        int lineStart = 0;
        for (int i = 0; i < chunk.length; i++) {
            if (chunk[i] == '\n') {
                processLine(chunk, lineStart, i);
                lineStart = i + 1;
                totalLinesProcessed.incrementAndGet();
            }
        }
    }

    private void processLine(byte[] b, int start, int end) {
        int commaCount = 0, lastComma = -1, dStart = -1, dEnd = -1, latS = -1, latE = -1, lonS = -1, lonE = -1, lIdS = -1, lIdE = -1;
        for (int i = start; i < end; i++) {
            if (b[i] == ',') {
                commaCount++;
                if (commaCount == 4) latS = i + 1;
                else if (commaCount == 5) { latE = i; lonS = i + 1; }
                else if (commaCount == 6) lonE = i;
                else if (commaCount == 7) lIdS = i + 1;
                else if (commaCount == 8) lIdE = i;
                else if (commaCount == 10) dStart = i + 1;
                else if (commaCount == 11) dEnd = i;
                lastComma = i;
            }
        }

        try {
            int lineId = FastCsvParser.parseFastInt(b, lIdS, lIdE);
            if (!activeRoutes.isEmpty() && !activeRoutes.contains(lineId)) return;

            int busId = FastCsvParser.parseFastInt(b, lastComma + 1, end);
            double lat = FastCsvParser.parseFastLong(b, latS, latE) / GeoConstants.COORD_SCALE;
            double lon = FastCsvParser.parseFastLong(b, lonS, lonE) / GeoConstants.COORD_SCALE;
            
            // "2023-05-15 10:05:00" -> 19 chars
            if (dEnd - dStart < 19) return;
            long ts = parseTimestamp(b, dStart);
            String ym = new String(b, dStart, 7);

            SortBuffer.GpsRecord record = new SortBuffer.GpsRecord(ts, lat, lon, lineId, ym);
            List<SortBuffer.GpsRecord> ready = sortBuffer.addAndGetReady(busId, record);
            calculateVelocities(ready);

        } catch (Exception ignored) {}
    }

    private long parseTimestamp(byte[] b, int s) {
        int y = (b[s]-'0')*1000 + (b[s+1]-'0')*100 + (b[s+2]-'0')*10 + (b[s+3]-'0');
        int m = (b[s+5]-'0')*10 + (b[s+6]-'0');
        int d = (b[s+8]-'0')*10 + (b[s+9]-'0');
        int hh = (b[s+11]-'0')*10 + (b[s+12]-'0');
        int mm = (b[s+14]-'0')*10 + (b[s+15]-'0');
        int ss = (b[s+17]-'0')*10 + (b[s+18]-'0');
        return java.time.LocalDateTime.of(y, m, d, hh, mm, ss).toInstant(java.time.ZoneOffset.UTC).toEpochMilli();
    }

    private void calculateVelocities(List<SortBuffer.GpsRecord> records) {
        if (records.size() < 2) return;
        SortBuffer.GpsRecord prev = records.get(0);
        for (int i = 1; i < records.size(); i++) {
            SortBuffer.GpsRecord curr = records.get(i);
            double[] res = SegmentCalculator.calculateSegment(prev, curr);
            if (res != null) {
                RouteMonthKey key = new RouteMonthKey(curr.lineId, curr.yearMonth);
                double[] acc = localAggregation.computeIfAbsent(key, k -> new double[]{0.0, 0.0});
                acc[0] += res[0]; acc[1] += res[1];
            }
            prev = curr;
        }
    }

    private void flushSortBuffer() {
        for (List<SortBuffer.GpsRecord> records : sortBuffer.flushAll().values()) {
            calculateVelocities(records);
        }
    }

    public Map<RouteMonthKey, double[]> getResults() { return localAggregation; }
}
