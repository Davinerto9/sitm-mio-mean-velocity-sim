package co.sitm.util;

import java.util.*;

/**
 * Buffer de reordenamiento PRIMITIVO (Struct of Arrays).
 * OPTIMIZACIÓN EXTREMA: Elimina la creación de 800M de objetos GpsRecord.
 * Usa arreglos planos para mantener los datos calientes en el cache del CPU.
 */
public final class SortBuffer {

    private final int flushThreshold;
    
    // Almacenamiento primitivo (SoA)
    private final Map<Integer, long[]>   tsBufs   = new HashMap<>(10_000);
    private final Map<Integer, double[]> latBufs  = new HashMap<>(10_000);
    private final Map<Integer, double[]> lonBufs  = new HashMap<>(10_000);
    private final Map<Integer, int[]>    lIdBufs  = new HashMap<>(10_000);
    private final Map<Integer, String[]> ymBufs   = new HashMap<>(10_000);
    private final Map<Integer, Integer>  cursors  = new HashMap<>(10_000);

    public SortBuffer(int flushThreshold) {
        this.flushThreshold = flushThreshold;
    }

    /**
     * Añade datos de forma primitiva. Devuelve true si el buffer de este bus está lleno.
     */
    public boolean addPrimitive(int busId, long ts, double lat, double lon, int lineId, String ym) {
        long[] tsArr = tsBufs.computeIfAbsent(busId, k -> new long[flushThreshold]);
        int pos = cursors.getOrDefault(busId, 0);

        tsArr[pos] = ts;
        latBufs.computeIfAbsent(busId, k -> new double[flushThreshold])[pos] = lat;
        lonBufs.computeIfAbsent(busId, k -> new double[flushThreshold])[pos] = lon;
        lIdBufs.computeIfAbsent(busId, k -> new int[flushThreshold])[pos]    = lineId;
        ymBufs.computeIfAbsent(busId, k -> new String[flushThreshold])[pos]  = ym;

        pos++;
        if (pos < flushThreshold) {
            cursors.put(busId, pos);
            return false;
        }
        
        // Ordenamiento in-place (Bubble simplificado para N=50 o QuickSort manual)
        // Dado que N=50 es pequeño, ordenamos por TS
        sort(busId, pos);
        return true;
    }

    private void sort(int busId, int size) {
        long[] ts = tsBufs.get(busId);
        double[] lat = latBufs.get(busId);
        double[] lon = lonBufs.get(busId);
        int[] lid = lIdBufs.get(busId);
        String[] ym = ymBufs.get(busId);

        // Simple insertion sort para N pequeño (muy rápido para datos casi ordenados)
        for (int i = 1; i < size; i++) {
            long keyTs = ts[i];
            double keyLat = lat[i];
            double keyLon = lon[i];
            int keyLid = lid[i];
            String keyYm = ym[i];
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
    public double[] getLat(int busId) { return latBufs.get(busId); }
    public double[] getLon(int busId) { return lonBufs.get(busId); }
    public int[] getLid(int busId) { return lIdBufs.get(busId); }
    public String[] getYm(int busId) { return ymBufs.get(busId); }

    public void resetCursor(int busId, int newPos) { cursors.put(busId, newPos); }

    public Set<Integer> getActiveBuses() { return cursors.keySet(); }
    
    public void flushBus(int busId) {
        int size = cursors.getOrDefault(busId, 0);
        if (size > 0) sort(busId, size);
    }
}
