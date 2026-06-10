package co.sitm.master.engine;

import co.sitm.partition.SeparableDependenciesPartitioner;
import co.sitm.protocol.ReliableSignaling;

import java.io.*;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Dispatcher Valkiria con BACKPRESSURE ESTRICTO.
 * Evita el OOM deteniendo la lectura si los Workers no pueden seguir el ritmo.
 */
public class PartitionDispatcher {

    private static final int BUFFER_MARGIN = 16384;
    private static final int READ_BUFFER   = 16 * 1024 * 1024; 
    private static final int CHUNK_SIZE    = ReliableSignaling.GUARANTEED_CHUNK_SIZE;

    private final String               csvPath;
    private final int                  numWorkers;
    private final BlockingQueue<byte[]>[] workerQueues;

    // Pool de tamaño FIJO para evitar OOM
    private final BlockingQueue<byte[]> bufferPool;
    private final byte[][] currentChunks;
    private final int[]    currentCursors;

    private final AtomicBoolean isFinished = new AtomicBoolean(false);
    private long startTime;

    public PartitionDispatcher(String csvPath, int numWorkers, BlockingQueue<byte[]>[] workerQueues) {
        this.csvPath      = csvPath;
        this.numWorkers   = numWorkers;
        this.workerQueues = workerQueues;
        this.currentChunks = new byte[numWorkers][];
        this.currentCursors = new int[numWorkers];
        
        // 2000 buffers = 2GB de RAM. Suficiente para prefetch.
        this.bufferPool = new ArrayBlockingQueue<>(2000);
        for (int i = 0; i < 2000; i++) {
            bufferPool.add(new byte[CHUNK_SIZE + BUFFER_MARGIN]);
        }
    }

    public void start(long startTime) {
        this.startTime = startTime;
        try (FileInputStream fis = new FileInputStream(csvPath)) {
            byte[] readBuf  = new byte[READ_BUFFER];
            int bytesRead, leftoverLen = 0;
            long totalRead = 0;

            while ((bytesRead = fis.read(readBuf, leftoverLen, READ_BUFFER - leftoverLen)) != -1) {
                int limit = leftoverLen + bytesRead;
                int lineStart = 0;
                
                for (int i = 0; i < limit; i++) {
                    if (readBuf[i] == '\n') {
                        routeLineInlined(readBuf, lineStart, i);
                        totalRead++;
                        lineStart = i + 1;
                        if (totalRead % 10_000_000 == 0) logProgress(totalRead);
                    }
                }
                leftoverLen = limit - lineStart;
                if (leftoverLen > 0) System.arraycopy(readBuf, lineStart, readBuf, 0, leftoverLen);
            }
            finalizeProduction(totalRead);
        } catch (Exception e) { e.printStackTrace(); }
    }

    private void routeLineInlined(byte[] b, int start, int end) throws InterruptedException {
        int lastComma = -1;
        for (int i = end - 1; i >= start; i--) {
            if (b[i] == ',') { lastComma = i; break; }
        }
        if (lastComma == -1) return;

        int bId = 0;
        for (int i = lastComma + 1; i < end; i++) bId = bId * 10 + (b[i] - 48);
        
        int slot = SeparableDependenciesPartitioner.separateDependencies(bId, numWorkers);

        if (currentChunks[slot] == null) {
            // BACKPRESSURE: take() bloquea al Master si el pool está vacío.
            currentChunks[slot] = bufferPool.take(); 
            currentCursors[slot] = 0;
        }

        byte[] buf = currentChunks[slot];
        int cur = currentCursors[slot];
        int len = end - start;
        System.arraycopy(b, start, buf, cur, len);
        cur += len;
        buf[cur++] = '\n';
        currentCursors[slot] = cur;

        if (cur >= CHUNK_SIZE) {
            // offer() con timeout o put() para asegurar entrega
            workerQueues[slot].put(buf);
            currentChunks[slot] = null;
        }
    }

    private void finalizeProduction(long totalRead) throws InterruptedException {
        for (int i = 0; i < numWorkers; i++) {
            if (currentChunks[i] != null && currentCursors[i] > 0) {
                workerQueues[i].put(currentChunks[i]);
            }
            workerQueues[i].put(ReliableSignaling.EOF_SIGNAL);
        }
        isFinished.set(true);
        System.out.println("[Dispatcher] FINALIZADO. Líneas: " + totalRead);
    }
    
    public void releaseBuffer(byte[] buffer) {
        // Devolver al pool fijo (offer no bloqueante ya que el pool tiene capacidad fija)
        if (buffer != null && buffer.length >= CHUNK_SIZE) {
            bufferPool.offer(buffer);
        }
    }

    private void logProgress(long totalRead) {
        double elapsed = (System.currentTimeMillis() - startTime) / 1000.0;
        System.out.printf("[Dispatcher] %,d líneas | %.2f MB/s%n",
                totalRead, (totalRead * 125.0 / 1024 / 1024) / elapsed);
    }

    public boolean isFinished() { return isFinished.get(); }
}
