package co.sitm.util;

import co.sitm.model.RouteMonthKey;
import java.util.*;

public class SortBuffer {
    
    public static class GpsRecord {
        public final long ts;
        public final double lat;
        public final double lon;
        public final int lineId;
        public final String yearMonth;

        public GpsRecord(long ts, double lat, double lon, int lineId, String yearMonth) {
            this.ts = ts;
            this.lat = lat;
            this.lon = lon;
            this.lineId = lineId;
            this.yearMonth = yearMonth;
        }
    }

    private final Map<Integer, TreeMap<Long, GpsRecord>> buffers = new HashMap<>();
    private final int flushThreshold;

    public SortBuffer(int flushThreshold) {
        this.flushThreshold = flushThreshold;
    }

    public List<GpsRecord> addAndGetReady(int busId, GpsRecord record) {
        TreeMap<Long, GpsRecord> busBuffer = buffers.computeIfAbsent(busId, k -> new TreeMap<>());
        busBuffer.put(record.ts, record);

        if (busBuffer.size() >= flushThreshold) {
            List<GpsRecord> ready = new ArrayList<>(busBuffer.values());
            busBuffer.clear();
            // Re-añadimos el último para mantener continuidad en el siguiente cálculo de segmento
            GpsRecord last = ready.get(ready.size() - 1);
            busBuffer.put(last.ts, last);
            return ready;
        }
        return Collections.emptyList();
    }

    public Map<Integer, List<GpsRecord>> flushAll() {
        Map<Integer, List<GpsRecord>> allReady = new HashMap<>();
        for (Map.Entry<Integer, TreeMap<Long, GpsRecord>> entry : buffers.entrySet()) {
            if (!entry.getValue().isEmpty()) {
                allReady.put(entry.getKey(), new ArrayList<>(entry.getValue().values()));
                entry.getValue().clear();
            }
        }
        return allReady;
    }
}
