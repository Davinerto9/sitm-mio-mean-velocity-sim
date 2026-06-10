package co.sitm.util;

public final class GeoConstants {

    // Precalculadas una sola vez — cero trig en el ciclo caliente
    // Cali está a 3.4°N, lon_to_m = cos(3.4°) * 111_195 ≈ 111_000
    public static final double LAT_TO_M     = 111195.0;
    public static final double LON_TO_M     = 111000.0;

    // Filtros de calidad GPS
    public static final double THRESHOLD_SQ = 1.0;     // 1m² — bus moviéndose mínimamente
    public static final double MAX_SPEED_KMH = 120.0;  // 120 km/h — anomalía GPS
    public static final long   MAX_DT_MS    = 60000L; // 60 s — gap mayor = evento distinto

    // Las coordenadas vienen como enteros × 10^7 en el CSV
    public static final double COORD_SCALE  = 1e7;

    private GeoConstants() {}
}
