package co.sitm.visualizer;

import javafx.application.Platform;
import javafx.scene.web.WebEngine;

import javax.swing.Timer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;

/**
 * «component» RenderPump  —  Estación del operador CCO
 *
 * Responsabilidad única: leer el modelo de QueryState cada 300 ms y
 * proyectar los cambios al mapa Leaflet (map.html) mediante
 * Platform.runLater() → webEngine.executeScript().
 *
 * Clave para NF-03 — «la interfaz nunca se congela»:
 *  - Corre en un Timer Swing de 300 ms; no bloquea el EDT.
 *  - La escritura al WebView ocurre en el hilo JavaFX vía Platform.runLater.
 *  - Aplica un tope de MAX_POINTS_PER_POLYLINE puntos por polilínea
 *    con stride para que el DOM de Leaflet no crezca sin límite.
 *  - Los lotes de los workers llegan en orden arbitrario; el pump
 *    reordena por timestamp antes de dibujar.
 *
 * Separación con ConsumerThread:
 *  El pump NUNCA hace dequeue() ni toca Ice. Solo lee el modelo.
 */
public class RenderPump {

    static final int MAX_POINTS_PER_POLYLINE = 4000;
    static final int TICK_MS = 300;

    private final ConcurrentMap<String, QueryState> activeQueries;
    private final WebEngine webEngine;
    private final Runnable onAllDone;  // habilita botón "Reproducir" en BusSimulationApp
    private Timer timer;

    public RenderPump(ConcurrentMap<String, QueryState> activeQueries,
                      WebEngine webEngine,
                      Runnable onAllDone) {
        this.activeQueries = activeQueries;
        this.webEngine     = webEngine;
        this.onAllDone     = onAllDone;
    }

    public void start() {
        timer = new Timer(TICK_MS, e -> tick());
        timer.start();
    }

    public void stop() {
        if (timer != null) timer.stop();
    }

    // ── lógica del tick ───────────────────────────────────────────────────

    private void tick() {
        if (webEngine == null) return;

        StringBuilder js    = new StringBuilder();
        StringBuilder stats = new StringBuilder();
        boolean allDone = !activeQueries.isEmpty();

        for (QueryState qs : activeQueries.values()) {
            if (!qs.done) allDone = false;

            // Leer modelo de forma atómica
            boolean redraw;
            List<QueryState.DataPoint> best = null;
            synchronized (qs) {
                redraw   = qs.dirty;
                qs.dirty = false;
                if (redraw) {
                    best = bestBusPoints(qs);
                }
            }

            // Construir JS de actualización de polilínea
            if (redraw && best != null && best.size() > 1) {
                best.sort(Comparator.comparingLong(p -> p.ts));
                int stride = Math.max(1, best.size() / MAX_POINTS_PER_POLYLINE);
                StringBuilder arr = new StringBuilder("[");
                for (int i = 0; i < best.size(); i += stride) {
                    QueryState.DataPoint p = best.get(i);
                    arr.append(String.format(Locale.US, "[%.5f,%.5f],", p.lat, p.lon));
                }
                arr.setLength(arr.length() - 1);
                arr.append("]");

                js.append(String.format(Locale.US,
                        "setRouteTrajectory('%s',%s,'%s','%s',%b);",
                        qs.queryId, arr, qs.color, qs.routeName, !qs.fitted));
                qs.fitted = true;
            }

            // Panel de estadísticas
            String state = qs.done
                    ? String.format(Locale.US, "%.1f s ✓", qs.elapsedMs / 1000.0)
                    : "cargando...";
            stats.append(String.format(
                    "<span style='color:%s'>&#9632;</span> %s: %,d pts · %s<br>",
                    qs.color, qs.routeName, qs.totalPoints, state));
        }

        if (!activeQueries.isEmpty()) {
            js.append("setLoadStats(\"").append(stats.toString().replace("\"", "'")).append("\");");
        }

        if (js.length() > 0) {
            String script = js.toString();
            Platform.runLater(() -> {
                try { webEngine.executeScript(script); } catch (Exception ignored) { }
            });
        }

        if (allDone && onAllDone != null) {
            onAllDone.run();
        }
    }

    // ── utilidad privada ──────────────────────────────────────────────────

    /** Igual que la versión monolítica: dibujar el recorrido del bus con más puntos. */
    private List<QueryState.DataPoint> bestBusPoints(QueryState qs) {
        List<QueryState.DataPoint> best = null;
        for (Map.Entry<Integer, List<QueryState.DataPoint>> e : qs.busPoints.entrySet()) {
            if (best == null || e.getValue().size() > best.size()) {
                best = e.getValue();
            }
        }
        return best == null ? null : new ArrayList<>(best);
    }
}
