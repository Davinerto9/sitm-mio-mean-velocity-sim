package co.sitm.util;

public final class GeoConstants {

    // Precalculadas una sola vez — cero trig en el ciclo caliente
    public static final double LAT_TO_M  = 111_195.0; // metros por grado lat
    public static final double LON_TO_M  = 111_000.0; // metros por grado lon (Cali 3.4°N)

    // Filtros
    public static final double THRESHOLD_SQ  = 100.0;  // 10² m² — bus quieto
    public static final double MAX_SPEED_MS  = 33.3;   // 120 km/h — anomalía GPS
    public static final long   MAX_DT_MS     = 60_000L; // 60s en milisegundos

    // Lat/lon vienen como enteros × 10^7
    public static final double COORD_SCALE   = 1e7;

    private GeoConstants() {}
}