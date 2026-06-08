package co.sitm.datacenter;

import java.util.Map;

public class DataCenterServiceI {
    public Map<String, Long> getPartition(String csvPath, int nodeCount) {
        System.out.println("getPartition called (stub)");
        return null;
    }

    public int[] getActiveRoutes() {
        System.out.println("getActiveRoutes called (stub)");
        return new int[0];
    }
}
