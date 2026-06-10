package co.sitm.velocity;

import co.sitm.util.GeoConstants;
import co.sitm.util.SortBuffer.GpsRecord;

public class SegmentCalculator {
    
    public static double[] calculateSegment(GpsRecord prev, GpsRecord curr) {
        long dtMs = curr.ts - prev.ts;
        
        // Filtros de calidad (Integridad)
        if (dtMs > 0 && dtMs <= GeoConstants.MAX_DT_MS && curr.lineId == prev.lineId) {
            double dy = (curr.lat - prev.lat) * GeoConstants.LAT_TO_M;
            double dx = (curr.lon - prev.lon) * GeoConstants.LON_TO_M;
            double dSq = dy * dy + dx * dx;
            
            if (dSq >= GeoConstants.THRESHOLD_SQ) {
                double v = Math.sqrt(dSq) / (dtMs / 1000.0);
                if (v <= GeoConstants.MAX_SPEED_MS) {
                    return new double[]{v, 1.0}; // [velocidad, contador_segmento]
                }
            }
        }
        return null;
    }
}
