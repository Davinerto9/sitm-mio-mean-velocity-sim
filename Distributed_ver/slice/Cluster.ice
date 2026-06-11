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
        
        // ── Adición mínima: arrancar una consulta de visualización ────────
        // Devuelve el queryId con el que el visualizador consumirá la cola.
        // "" si no hay CSV disponible.
        string requestTrajectory(int lineId, long fromTs, long toTs);
    };

    // ── Tipos del patrón Asynchronous Queuing (visualización) ────────────
    struct GeoPoint {
        long   ts;
        double lat;
        double lon;
        int    busId;
    };
    sequence<GeoPoint> GeoPointSeq;

    struct PointBatch {
        string     queryId;
        int        seq;    // -1 = sondeo vacío (cola aún sin datos)
        bool       last;   // true = centinela de fin de flujo
        GeoPointSeq points;
    };

    interface TrajectoryQueue {
        void       enqueue(PointBatch batch);                    // productor
        PointBatch dequeue(string queryId, int timeoutMs);       // consumidor
        void       release(string queryId);
    };
    
};
