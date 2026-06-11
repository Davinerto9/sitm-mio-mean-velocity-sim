module MIO {
    // List of active route IDs
    sequence<int> IntSeq;

    struct RouteMonthStats {
        double sumSpeed; // Sum of velocities of each segment
        long count;      // Segment count
    };

    dictionary<string, RouteMonthStats> PartialResults;

    sequence<byte> ByteSeq;

    interface MasterCoordinator {
        ByteSeq getTask(int workerIndex);

        IntSeq registerWorker(string workerId, int workerIndex);
        void addPartialResult(string workerId, PartialResults results);
        void heartbeat(string workerId);
        void reportError(string workerId, string errorMessage);
        string requestTrajectory(int lineId, long fromTs, long toTs);
    };

    struct GeoPoint {
        long   ts;
        double lat;
        double lon;
        int    busId;
    };
    sequence<GeoPoint> GeoPointSeq;

    struct PointBatch {
        string     queryId;
        int        seq;
        bool       last;
        GeoPointSeq points;
    };

    interface TrajectoryQueue {
        void       enqueue(PointBatch batch);                    // productor
        PointBatch dequeue(string queryId, int timeoutMs);       // consumidor
        void       release(string queryId);
    };
    
};
