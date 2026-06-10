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
    // This is the central server consumed by all Workers in the cluster.
    interface MasterCoordinator {
        // Workers call this to pull a data chunk from their dedicated queue.
        // Returns an empty sequence if EOF is reached.
        ByteSeq pullChunk(int workerIndex);

        // Workers call this upon startup to join the cluster and get their config.
        IntSeq registerWorker(string workerId, int workerIndex);
        
        // Workers call this to submit their local aggregates once processing is done.
        void submitResult(string workerId, PartialResults results);

        // Workers call this periodically to signal they are alive.
        void heartbeat(string workerId);

        // Workers call this to report a fatal error.
        void reportError(string workerId, string errorMessage);
    };
};
