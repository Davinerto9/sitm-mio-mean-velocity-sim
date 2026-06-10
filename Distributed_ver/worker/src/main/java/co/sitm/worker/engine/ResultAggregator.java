package co.sitm.worker.engine;

import MIO.RouteMonthStats;
import java.util.HashMap;
import java.util.Map;

/**
 * Aggregator de Alto Rendimiento.
 * Realiza la consolidación de forma eficiente al final del Worker.
 */
public final class ResultAggregator {

    /**
     * Consolida los resultados de todas las tareas.
     * Usa StringBuilder para evitar la lentitud de String.format.
     */
    public static Map<String, RouteMonthStats> aggregate(Iterable<IndependentComputationTask> tasks) {
        Map<String, RouteMonthStats> finalResults = new HashMap<>(16384);
        StringBuilder sb = new StringBuilder(32);

        for (IndependentComputationTask task : tasks) {
            long[] keys = task.getResultKeys();
            float[] speeds = task.getResultSpeeds();
            float[] counts = task.getResultCounts();

            for (int i = 0; i < keys.length; i++) {
                if (keys[i] == 0) continue;

                long k = keys[i];
                int lineId = (int)(k >> 32);
                int ymInt = (int)(k & 0xFFFFFFFFL);
                
                // Formateo manual ultra-rapido sin String.format
                sb.setLength(0);
                sb.append(lineId).append('_').append(ymInt / 100).append('-');
                int mm = ymInt % 100;
                if (mm < 10) sb.append('0');
                sb.append(mm);
                
                String keyStr = sb.toString();
                
                RouteMonthStats stats = finalResults.get(keyStr);
                if (stats == null) {
                    finalResults.put(keyStr, new RouteMonthStats(speeds[i], (long)counts[i]));
                } else {
                    stats.sumSpeed += speeds[i];
                    stats.count += (long)counts[i];
                }
            }
        }
        return finalResults;
    }
}
