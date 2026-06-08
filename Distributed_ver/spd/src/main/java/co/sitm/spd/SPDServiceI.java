package co.sitm.spd;

import java.util.Map;

public class SPDServiceI {
    public void processPartition(String jobId, String csvPath, long startOffset, long endOffset) {
        System.out.println("processPartition called (stub)");
        // TODO: lanzar pipeline local que lea bytes entre offsets y procese con
        // LocalProcessor
    }
}
