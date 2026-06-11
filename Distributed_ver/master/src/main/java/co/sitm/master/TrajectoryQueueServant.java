package co.sitm.master;

import MIO.GeoPoint;
import MIO.PointBatch;
import MIO.TrajectoryQueue;
import com.zeroc.Ice.Current;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * «component» TrajectoryQueueServant  —  NODO x104m03
 *
 * COLA del patrón Asynchronous Queuing para visualización de recorridos.
 *
 * Productores : hilos VizScanner lanzados por MasterCoordinatorI.requestTrajectory()
 * Consumidores : ConsumerThread(s) en la estación del operador (visualizer)
 *
 * El desacoplamiento temporal es la propiedad clave:
 *  - VizScanner encola lotes a su ritmo de lectura del CSV.
 *  - ConsumerThread drena a su ritmo de renderizado (300 ms pump).
 *  - Ninguno espera al otro; la cola absorbe la diferencia de velocidad.
 */
public class TrajectoryQueueServant implements TrajectoryQueue {

    // Una LinkedBlockingQueue por queryId activo
    private final ConcurrentHashMap<String, LinkedBlockingQueue<PointBatch>> queues =
            new ConcurrentHashMap<>();

    // ── API Ice: lado PRODUCTOR ──────────────────────────────────────────
    @Override
    public void enqueue(PointBatch batch, Current current) {
        get(batch.queryId).offer(batch);
    }

    // ── API Ice: lado CONSUMIDOR ─────────────────────────────────────────
    @Override
    public PointBatch dequeue(String queryId, int timeoutMs, Current current) {
        int wait = Math.min(Math.max(timeoutMs, 0), 2000); // nunca >2s en el servant
        try {
            PointBatch b = get(queryId).poll(wait, TimeUnit.MILLISECONDS);
            if (b != null) return b;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        // Lote de sondeo vacío: seq=-1, last=false → ConsumerThread reintenta
        return new PointBatch(queryId, -1, false, new GeoPoint[0]);
    }

    @Override
    public void release(String queryId, Current current) {
        queues.remove(queryId);
    }

    // ── Llamado internamente por VizScanner al terminar el escaneo ────────
    /** Encola el centinela de fin de flujo para que ConsumerThread cierre. */
    void finish(String queryId) {
        get(queryId).offer(new PointBatch(queryId, Integer.MAX_VALUE, true, new GeoPoint[0]));
    }

    private LinkedBlockingQueue<PointBatch> get(String queryId) {
        return queues.computeIfAbsent(queryId, k -> new LinkedBlockingQueue<>());
    }
}
