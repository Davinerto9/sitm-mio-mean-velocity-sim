package co.sitm.partition;

public final class SeparableDependenciesPartitioner {

    public static int separateDependencies(int busId, int totalWorkers) {
        if (totalWorkers <= 0) return 0;
        return Math.abs(busId % totalWorkers);
    }
}
