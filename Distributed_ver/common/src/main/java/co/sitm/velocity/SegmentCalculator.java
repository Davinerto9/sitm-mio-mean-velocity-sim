package co.sitm.velocity;

import co.sitm.util.GeoConstants;

/**
 * Cálculo de velocidad entre dos registros GPS consecutivos.
 * Optimizado para alto rendimiento y baja latencia (Zero-Allocation).
 */
public final class SegmentCalculator {

    private final double[] result = new double[]{ 0.0, 1.0 };

    private SegmentCalculator() {}

    public static SegmentCalculator create() { return new SegmentCalculator(); }

    /**
     * Versión primitiva para evitar creación de objetos en el bucle caliente.
     * Retorna double[2] {velocidad_ms, 1.0} o null si es inválido.
     */
    public double[] calculateSegment(long t1, double lat1, double lon1, int lid1,
                                    long t2, double lat2, double lon2, int lid2) {
        // Filtro 1: mismo lineId
        if (lid1 != lid2) return null;

        // Filtro 2: dt válido
        long dtMs = t2 - t1;
        if (dtMs <= 0 || dtMs > GeoConstants.MAX_DT_MS) return null;

        // Filtro 3: cálculo geométrico optimizado (proyección euclidiana)
        double dy = (lat2 - lat1) * GeoConstants.LAT_TO_M;
        double dx = (lon2 - lon1) * GeoConstants.LON_TO_M;
        double dSq = dy * dy + dx * dx;

        if (dSq < GeoConstants.THRESHOLD_SQ) return null;

        double vMs = Math.sqrt(dSq) / (dtMs * 0.001); // metros por segundo
        double vKmh = vMs * 3.6;

        if (vKmh > GeoConstants.MAX_SPEED_KMH) return null;

        result[0] = vKmh;
        return result;
    }
}
