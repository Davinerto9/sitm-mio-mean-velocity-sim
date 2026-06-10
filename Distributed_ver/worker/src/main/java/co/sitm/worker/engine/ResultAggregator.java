package co.sitm.worker.engine;

import MIO.RouteMonthStats;
import co.sitm.model.RouteMonthKey;
import java.util.HashMap;
import java.util.Map;

/**
 * Utilidad para la fase de JOIN (Figura 3.14).
 * Consolida los resultados parciales de múltiples hilos en un reporte final.
 */
public final class ResultAggregator {

    /**
     * Une los resultados de todas las tareas independientes en un mapa único.
     * Se ejecuta en un solo hilo para evitar contención (Mecánica de Join).
     */
    public static Map<String, RouteMonthStats> aggregate(Iterable<IndependentComputationTask> tasks) {
        Map<String, RouteMonthStats> finalResults = new HashMap<>(8192);

        for (IndependentComputationTask task : tasks) {
            for (Map.Entry<RouteMonthKey, double[]> entry : task.getResults().entrySet()) {
                
                String key = entry.getKey().lineId + "_" + entry.getKey().yearMonth;
                double[] values = entry.getValue();

                RouteMonthStats stats = finalResults.computeIfAbsent(
                        key, k -> new RouteMonthStats(0.0, 0L));
                
                stats.sumSpeed += values[0];
                stats.count += (long) values[1];
            }
        }
        return finalResults;
    }
}
