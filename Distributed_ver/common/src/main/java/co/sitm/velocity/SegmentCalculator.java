package co.sitm.velocity;

import co.sitm.util.GeoConstants;
import co.sitm.util.SortBuffer.GpsRecord;

/**
 * Cálculo de velocidad entre dos registros GPS consecutivos ordenados por ts.
 *
 * Retorna double[2] = { velocidad_ms, 1.0 } para acumular directamente
 * en el mapa de agregación sin crear objetos intermedios.
 * Retorna null si el segmento no pasa los filtros de calidad.
 *
 * OPTIMIZACIONES:
 * 1. Sin objetos intermedios — opera directo sobre los campos de GpsRecord.
 * 2. Filtro de distancia antes de sqrt — evita raíz cuadrada en segmentos quietos.
 * 3. Filtro de dt antes de cualquier cálculo geométrico.
 * 4. resultado[] reutilizable por el caller para evitar allocation por segmento.
 */
public final class SegmentCalculator {

    // Buffer reutilizable por instancia — NO es thread-safe intencionalmente:
    // cada VelocityWorker tiene su propia instancia de SegmentCalculator.
    private final double[] result = new double[]{ 0.0, 1.0 };

    private SegmentCalculator() {}

    public static SegmentCalculator create() { return new SegmentCalculator(); }

    /**
     * Calcula el segmento entre prev y curr.
     *
     * @return double[2] {sumSpeed, count=1.0} reutilizable, o null si inválido.
     *         El caller NO debe guardar la referencia — se sobreescribe en la
     *         siguiente llamada. Copiar los valores si se necesitan persistir.
     */
    public double[] calculateSegment(GpsRecord prev, GpsRecord curr) {
        // Filtro 1: dt válido — más barato que cualquier cálculo geométrico
        long dtMs = curr.ts - prev.ts;
        if (dtMs <= 0 || dtMs > GeoConstants.MAX_DT_MS) return null;

        // Filtro 2: mismo lineId — no calcular segmentos entre rutas distintas
        if (curr.lineId != prev.lineId) return null;

        // Proyección euclidiana — sin trig, constantes precalculadas para Cali
        double dy = (curr.lat - prev.lat) * GeoConstants.LAT_TO_M;
        double dx = (curr.lon - prev.lon) * GeoConstants.LON_TO_M;
        double dSq = dy * dy + dx * dx;

        // Filtro 3: distancia mínima antes del sqrt — bus quieto o GPS ruidoso
        if (dSq < GeoConstants.THRESHOLD_SQ) return null;

        double v = Math.sqrt(dSq) / (dtMs * 0.001); // m/s

        // Filtro 4: velocidad máxima — anomalía GPS
        if (v > GeoConstants.MAX_SPEED_MS) return null;

        result[0] = v;
        // result[1] ya es 1.0 permanentemente
        return result;
    }
}
