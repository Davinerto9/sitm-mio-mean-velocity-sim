package co.sitm.master;

import MIO.GeoPoint;
import MIO.PointBatch;
import MIO.TrajectoryQueue;
import com.zeroc.Ice.Current;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;


public class TrajectoryQueueServant implements TrajectoryQueue {

    // Una LinkedBlockingQueue por queryId activo
    private final ConcurrentHashMap<String, LinkedBlockingQueue<PointBatch>> queues =
            new ConcurrentHashMap<>();

    @Override
    public void enqueue(PointBatch batch, Current current) {
        get(batch.queryId).offer(batch);
    }

    @Override
    public PointBatch dequeue(String queryId, int timeoutMs, Current current) {
        int wait = Math.min(Math.max(timeoutMs, 0), 2000);
        try {
            PointBatch b = get(queryId).poll(wait, TimeUnit.MILLISECONDS);
            if (b != null) return b;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return new PointBatch(queryId, -1, false, new GeoPoint[0]);
    }

    @Override
    public void release(String queryId, Current current) {
        queues.remove(queryId);
    }

    public void finish(String queryId) {
        get(queryId).offer(new PointBatch(queryId, Integer.MAX_VALUE, true, new GeoPoint[0]));
    }

    private LinkedBlockingQueue<PointBatch> get(String queryId) {
        return queues.computeIfAbsent(queryId, k -> new LinkedBlockingQueue<>());
    }
}
