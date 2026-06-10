package co.sitm.util;

import java.util.*;

/**
 * Buffer de reordenamiento PRIMITIVO.
 */
public final class SortBuffer {

    private final int flushThreshold;
    
    private final Map<Integer, long[]>   tsBufs   = new HashMap<>(10_000);
    private final Map<Integer, float[]>  latBufs  = new HashMap<>(10_000);
    private final Map<Integer, float[]>  lonBufs  = new HashMap<>(10_000);
    private final Map<Integer, int[]>    lIdBufs  = new HashMap<>(10_000);
    private final Map<Integer, int[]>    ymBufs   = new HashMap<>(10_000); 
    private final Map<Integer, Integer>  cursors  = new HashMap<>(10_000);

    public SortBuffer(int flushThreshold) {
        this.flushThreshold = flushThreshold;
    }

    public boolean addPrimitive(int busId, long ts, float lat, float lon, int lineId, int ymInt) {
        long[] tsArr = tsBufs.computeIfAbsent(busId, k -> new long[flushThreshold]);
        int pos = cursors.getOrDefault(busId, 0);

        tsArr[pos] = ts;
        latBufs.computeIfAbsent(busId, k -> new float[flushThreshold])[pos] = lat;
        lonBufs.computeIfAbsent(busId, k -> new float[flushThreshold])[pos] = lon;
        lIdBufs.computeIfAbsent(busId, k -> new int[flushThreshold])[pos]    = lineId;
        ymBufs.computeIfAbsent(busId, k -> new int[flushThreshold])[pos]     = ymInt;

        pos++;
        if (pos < flushThreshold) {
            cursors.put(busId, pos);
            return false;
        }
        
        sort(busId, pos);
        return true;
    }

    private void sort(int busId, int size) {
        long[] ts = tsBufs.get(busId);
        float[] lat = latBufs.get(busId);
        float[] lon = lonBufs.get(busId);
        int[] lid = lIdBufs.get(busId);
        int[] ym = ymBufs.get(busId);

        for (int i = 1; i < size; i++) {
            long keyTs = ts[i];
            float keyLat = lat[i];
            float keyLon = lon[i];
            int keyLid = lid[i];
            int keyYm = ym[i];
            int j = i - 1;
            while (j >= 0 && ts[j] > keyTs) {
                ts[j+1] = ts[j];
                lat[j+1] = lat[j];
                lon[j+1] = lon[j];
                lid[j+1] = lid[j];
                ym[j+1] = ym[j];
                j--;
            }
            ts[j+1] = keyTs;
            lat[j+1] = keyLat;
            lon[j+1] = keyLon;
            lid[j+1] = keyLid;
            ym[j+1] = keyYm;
        }
    }

    public int getCursor(int busId) { return cursors.getOrDefault(busId, 0); }
    public long[] getTs(int busId) { return tsBufs.get(busId); }
    public float[] getLat(int busId) { return latBufs.get(busId); }
    public float[] getLon(int busId) { return lonBufs.get(busId); }
    public int[] getLid(int busId) { return lIdBufs.get(busId); }
    public int[] getYm(int busId) { return ymBufs.get(busId); }

    public void resetCursor(int busId, int newPos) { cursors.put(busId, newPos); }
    public Set<Integer> getActiveBuses() { return cursors.keySet(); }
    
    public void flushBus(int busId) {
        int size = cursors.getOrDefault(busId, 0);
        if (size > 0) sort(busId, size);
    }
}
