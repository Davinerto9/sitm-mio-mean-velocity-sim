package co.sitm.velocity;

import co.sitm.util.GeoConstants;

/**
 * Motor de Cálculo 100% FLOAT. 
 * Optimizado para máxima afinidad con registros vectoriales del CPU (SIMD).
 */
public final class SegmentCalculator {

    private final float[] result = new float[]{ 0.0f, 1.0f };

    private SegmentCalculator() {}

    public static SegmentCalculator create() { return new SegmentCalculator(); }

    /**
     * Versión nativa en FLOAT para evitar conversiones costosas en el i9.
     */
    public float[] calculateSegment(long t1, float lat1, float lon1, int lid1,
                                   long t2, float lat2, float lon2, int lid2) {
        if (lid1 != lid2) return null;

        long dtMs = t2 - t1;
        if (dtMs <= 0 || dtMs > GeoConstants.MAX_DT_MS) return null;

        // Geometría en float (Suficiente precisión para SITM-MIO)
        float dy = (lat2 - lat1) * (float)GeoConstants.LAT_TO_M;
        float dx = (lon2 - lon1) * (float)GeoConstants.LON_TO_M;
        float dSq = dy * dy + dx * dx;

        if (dSq < (float)GeoConstants.THRESHOLD_SQ) return null;

        float vMs = (float) (Math.sqrt(dSq) / (dtMs * 0.001f));
        float vKmh = vMs * 3.6f;

        if (vKmh > (float)GeoConstants.MAX_SPEED_KMH) return null;

        result[0] = vKmh;
        return result;
    }
}
