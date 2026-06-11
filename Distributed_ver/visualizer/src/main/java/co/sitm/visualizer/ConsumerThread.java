package co.sitm.visualizer;

import MIO.GeoPoint;
import MIO.PointBatch;
import MIO.TrajectoryQueuePrx;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;


public class ConsumerThread implements Runnable {

    private final TrajectoryQueuePrx queue;
    private final QueryState state;
    private final Runnable onDone;   // notificado en el hilo del consumidor

    public ConsumerThread(TrajectoryQueuePrx queue, QueryState state, Runnable onDone) {
        this.queue  = queue;
        this.state  = state;
        this.onDone = onDone;
    }

    public void start() {
        Thread t = new Thread(this, "consumer-" + state.routeName);
        t.setDaemon(true);
        t.start();
    }

    @Override
    public void run() {
        while (true) {
            PointBatch batch;
            try {
                batch = queue.dequeue(state.queryId, 800);
            } catch (Exception e) {
                System.err.printf("[consumer %s] error: %s%n", state.routeName, e.getMessage());
                state.markDone(-1);
                if (onDone != null) onDone.run();
                return;
            }

            if (batch.seq == -1) continue;

            if (batch.points.length > 0) {
                writeToModel(batch.points);
            }

            if (batch.last) {
                long elapsed = System.currentTimeMillis() - state.t0;
                state.markDone(elapsed);
                releaseSafely();
                if (onDone != null) onDone.run();
                System.out.printf("[consumer %s] terminado: %,d pts en %.2f s%n",
                        state.routeName, state.totalPoints, elapsed / 1000.0);
                return;
            }
        }
    }

    private void writeToModel(GeoPoint[] points) {
        synchronized (state) {
            for (GeoPoint p : points) {
                state.busPoints
                        .computeIfAbsent(p.busId, k -> new ArrayList<>())
                        .add(new QueryState.DataPoint(p.lat, p.lon, p.ts));
                state.totalPoints++;
            }
            state.dirty = true;
        }
    }

    private void releaseSafely() {
        try { queue.release(state.queryId); } catch (Exception ignored) { }
    }
}
