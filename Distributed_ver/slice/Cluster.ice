module MIO {
    // List of active route IDs
    sequence<int> IntSeq;

    // Aggregated numerical statistics for a given Route-Month combination.
    struct RouteMonthStats {
        double sumSpeed; // Sum of velocities of each segment
        long count;      // Segment count
    };

    // A dictionary of partial results computed by a single Worker.
    dictionary<string, RouteMonthStats> PartialResults;

    // Byte sequence for chunk transmission
    sequence<byte> ByteSeq;

    // Interface implemented by the MASTER_ORCHESTRATOR.
    interface MasterCoordinator {
        // Workers call this to pull a data chunk from their dedicated queue.
        // Returns an empty sequence if EOF is reached.
        ByteSeq getTask(int workerIndex);

        IntSeq registerWorker(string workerId, int workerIndex);
        void addPartialResult(string workerId, PartialResults results);
        void heartbeat(string workerId);
        void reportError(string workerId, string errorMessage);
    };
};
