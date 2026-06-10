package co.sitm.util;

public final class GeoConstants {

    // Precalculadas una sola vez — cero trig en el ciclo caliente
    // Optimizadas a float para reducir el consumo de memoria y CPU
    public static final float LAT_TO_M     = 111195.0f;
    public static final float LON_TO_M     = 111000.0f;

    // Filtros de calidad GPS
    public static final float THRESHOLD_SQ = 1.0f;     
    public static final float MAX_SPEED_KMH = 120.0f;  
    public static final long  MAX_DT_MS    = 60000L;  

    // Optimizacion: Precalcular el inverso para evitar divisiones costosas
    public static final float INV_COORD_SCALE = 1.0f / 1e7f;
    public static final double COORD_SCALE  = 1e7;

    private GeoConstants() {}
}
