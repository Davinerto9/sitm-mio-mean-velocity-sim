module SITM {

    struct TaskAssignment {
        string jobId;
        string csvPath;
        long   startOffset;
        long   endOffset;
    };

    struct RouteMonthStats {
        double sumSpeedMs;
        double count;
    };

    dictionary PartialResults;

    interface WorkerService {
        void startTask(TaskAssignment task);
    };

    interface MasterService {
        void registerWorker(string workerId, string workerEndpoint);
        void submitResults(string workerId, string jobId, PartialResults results);
    };

    interface QueryService {
        string startJob();
        PartialResults getResults(string jobId);
    };
};
