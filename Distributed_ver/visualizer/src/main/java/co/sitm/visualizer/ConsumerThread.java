package co.sitm.visualizer;

import MIO.GeoPoint;
import MIO.PointBatch;
import MIO.TrajectoryQueuePrx;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * «component» ConsumerThread  —  Estación del operador CCO
 *
 * CONSUMIDOR del patrón Asynchronous Queuing.
 *
 * Clave para NF-03 — «la interfaz no debe congelarse»:
 *  - Corre en un hilo de fondo completamente separado del EDT (Swing)
 *    y del hilo JavaFX. Nunca llama webEngine.executeScript() ni
 *    ningún método de UI.
 *  - Solo escribe en QueryState (modelo compartido con RenderPump)
 *    usando el monitor del objeto como única sincronización.
 *  - Hace dequeue() con timeout acotado; si la cola está vacía
 *    (batch.seq == -1) simplemente reintenta sin busy-wait.
 *  - Cuando recibe el lote centinela (last == true), marca el estado
 *    como terminado, registra el tiempo total y notifica a un listener.
 *
 * Separación con RenderPump:
 *  ConsumerThread escribe el MODELO.
 *  RenderPump lee el modelo y actualiza la VISTA.
 *  El modelo es el único punto de contacto entre ambos.
 */
public class ConsumerThread implements Runnable {

    private final TrajectoryQueuePrx queue;
    private final QueryState state;
    private final Runnable onDone;   // notificado en el hilo del consumidor

    public ConsumerThread(TrajectoryQueuePrx queue, QueryState state, Runnable onDone) {
        this.queue  = queue;
        this.state  = state;
        this.onDone = onDone;
    }

    /**
     * Inicia el consumidor como hilo de fondo (daemon).
     * Un hilo daemon no impide que la JVM cierre al salir la GUI.
     */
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
                // 800 ms de espera: no bloquea el pool de hilos del servidor Ice
                batch = queue.dequeue(state.queryId, 800);
            } catch (Exception e) {
                System.err.printf("[consumer %s] error: %s%n", state.routeName, e.getMessage());
                state.markDone(-1);
                if (onDone != null) onDone.run();
                return;
            }

            // Lote de sondeo vacío (seq == -1): aún no hay datos, reintentar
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

    // ── privado ──────────────────────────────────────────────────────────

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
