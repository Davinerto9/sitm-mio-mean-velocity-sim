package co.sitm.worker.engine;

import MIO.RouteMonthStats;
import java.util.HashMap;
import java.util.Map;

/**
 * Aggregator para tablas hash primitivas.
 */
public final class ResultAggregator {

    public static Map<String, RouteMonthStats> aggregate(Iterable<IndependentComputationTask> tasks) {
        Map<String, RouteMonthStats> finalResults = new HashMap<>(8192);

        for (IndependentComputationTask task : tasks) {
            long[] keys = task.getResultKeys();
            float[] speeds = task.getResultSpeeds();
            float[] counts = task.getResultCounts();

            for (int i = 0; i < keys.length; i++) {
                if (keys[i] == 0) continue;

                long k = keys[i];
                int lineId = (int)(k >> 32);
                int ymInt = (int)(k & 0xFFFFFFFFL);
                
                String keyStr = lineId + "_" + (ymInt / 100) + "-" + String.format("%02d", ymInt % 100);
                
                RouteMonthStats stats = finalResults.computeIfAbsent(
                        keyStr, x -> new RouteMonthStats(0.0f, 0L));
                
                stats.sumSpeed += speeds[i];
                stats.count += (long) counts[i];
            }
        }
        return finalResults;
    }
}
