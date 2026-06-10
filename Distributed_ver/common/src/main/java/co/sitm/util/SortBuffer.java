package co.sitm.util;

/**
 * SortBuffer de Memoria Plana (Flat Memory).
 * Un solo bloque de memoria contigua para máxima afinidad de caché.
 */
public final class SortBuffer {

    private static final int THRESHOLD = 64; 
    private static final int SHIFT     = 6;  // 2^6 = 64
    private static final int MAX_BUSES = 12001; 
    
    private final long[]   tsData  = new long[MAX_BUSES << SHIFT];
    private final float[]  latData = new float[MAX_BUSES << SHIFT];
    private final float[]  lonData = new float[MAX_BUSES << SHIFT];
    private final int[]    lIdData = new int[MAX_BUSES << SHIFT];
    private final int[]    ymData  = new int[MAX_BUSES << SHIFT];
    private final int[]    cursors = new int[MAX_BUSES];
    
    private final java.util.BitSet activeBuses = new java.util.BitSet(MAX_BUSES);

    public SortBuffer(int ignored) {} 

    public boolean addPrimitive(int busId, long ts, float lat, float lon, int lineId, int ymInt) {
        if (busId < 0 || busId >= MAX_BUSES) return false;

        int base = busId << SHIFT;
        int pos  = cursors[busId];
        int idx  = base + pos;

        tsData[idx]  = ts;
        latData[idx] = lat;
        lonData[idx] = lon;
        lIdData[idx] = lineId;
        ymData[idx]  = ymInt;

        if (pos == 0) activeBuses.set(busId);

        pos++;
        if (pos < THRESHOLD) {
            cursors[busId] = pos;
            return false;
        }
        
        sort(busId, pos);
        return true;
    }

    private void sort(int busId, int size) {
        int base = busId << SHIFT;
        for (int i = 1; i < size; i++) {
            long kT = tsData[base+i]; float kLa = latData[base+i]; float kLo = lonData[base+i]; 
            int kLi = lIdData[base+i]; int kY = ymData[base+i];
            int j = i - 1;
            while (j >= 0 && tsData[base+j] > kT) {
                int curr = base + j;
                int next = curr + 1;
                tsData[next] = tsData[curr]; latData[next] = latData[curr]; 
                lonData[next] = lonData[curr]; lIdData[next] = lIdData[curr]; ymData[next] = ymData[curr];
                j--;
            }
            tsData[base+j+1] = kT; latData[base+j+1] = kLa; lonData[base+j+1] = kLo; 
            lIdData[base+j+1] = kLi; ymData[base+j+1] = kY;
        }
    }

    public int getCursor(int bId) { return cursors[bId]; }
    public long[] getTsData()  { return tsData; }
    public float[] getLatData() { return latData; }
    public float[] getLonData() { return lonData; }
    public int[] getLidData()  { return lIdData; }
    public int[] getYmData()   { return ymData; }
    public int getBase(int bId) { return bId << SHIFT; }

    public void resetCursor(int bId, int newPos) { cursors[bId] = newPos; }
    public java.util.BitSet getActiveBuses() { return activeBuses; }
    
    public void flushBus(int busId) {
        if (cursors[busId] > 0) sort(busId, cursors[busId]);
    }
}
