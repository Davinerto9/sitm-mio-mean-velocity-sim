package co.sitm.cco;

import java.util.Map;

public class CCOServiceI {
    public void submitResults(String spdId, String jobId, Map<String, Object> partial) {
        System.out.println("submitResults called from " + spdId + " for job " + jobId + " (stub)");
    }

    public Map<String, Object> queryResults(String jobId) {
        System.out.println("queryResults called for " + jobId + " (stub)");
        return null;
    }
}
