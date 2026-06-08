package co.sitm.cco;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class ResultAggregator {
    private final Map<String, Map<String, Object>> store = new ConcurrentHashMap<>();

    public void addPartial(String jobId, Map<String, Object> partial) {
        store.computeIfAbsent(jobId, k -> new ConcurrentHashMap<>()).putAll(partial);
    }

    public Map<String, Object> get(String jobId) {
        return store.get(jobId);
    }
}
