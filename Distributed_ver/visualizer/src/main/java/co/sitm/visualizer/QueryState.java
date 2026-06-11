package co.sitm.visualizer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Modelo compartido entre ConsumerThread (escritor) y RenderPump (lector).
 *
 * La única sincronización necesaria es el bloque synchronized(state)
 * en los puntos de lectura y escritura de busPoints/dirty/done.
 * Los campos volatile (dirty, done, elapsedMs, totalPoints) son leídos
 * por el pump sin bloquear; la escritura confirmada sigue siendo sincronizada.
 */
public class QueryState {

    public final String queryId;
    public final String routeName;
    public final String color;
    public final long   t0 = System.currentTimeMillis();

    /** Puntos por bus: escritos por ConsumerThread, leídos por RenderPump. */
    public final Map<Integer, List<DataPoint>> busPoints = new HashMap<>();

    public volatile boolean dirty     = false;
    public volatile boolean done      = false;
    public volatile long    elapsedMs = -1;
    public volatile int     totalPoints = 0;  // puede ser leído sin sync (eventual)

    /** true cuando el RenderPump ya hizo fitBounds() por primera vez. */
    public boolean fitted = false;

    public QueryState(String queryId, String routeName, String color) {
        this.queryId   = queryId;
        this.routeName = routeName;
        this.color     = color;
    }

    public void markDone(long elapsed) {
        synchronized (this) {
            this.elapsedMs = elapsed;
            this.done      = true;
            this.dirty     = true;
        }
    }

    // ── punto geográfico (solo datos, sin Ice) ────────────────────────────

    public static class DataPoint {
        public final double lat, lon;
        public final long ts;
        public DataPoint(double lat, double lon, long ts) {
            this.lat = lat; this.lon = lon; this.ts = ts;
        }
    }
}
