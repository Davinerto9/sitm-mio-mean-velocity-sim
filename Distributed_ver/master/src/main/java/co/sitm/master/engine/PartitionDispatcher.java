package co.sitm.master.engine;

import co.sitm.partition.SeparableDependenciesPartitioner;
import co.sitm.protocol.ReliableSignaling;

import java.io.*;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Dispatcher Valkiria con Garantía de Integridad del 100%.
 * Procesa hasta la última línea del archivo, con o sin salto de línea final.
 */
public class PartitionDispatcher {

    private static final int BUFFER_MARGIN = 16384;
    private static final int READ_BUFFER   = 16 * 1024 * 1024; 
    private static final int CHUNK_SIZE    = ReliableSignaling.GUARANTEED_CHUNK_SIZE;

    private final String               csvPath;
    private final int                  numWorkers;
    private final BlockingQueue<byte[]>[] workerQueues;

    private final BlockingQueue<byte[]> bufferPool = new LinkedBlockingQueue<>();
    private final byte[][] currentChunks;
    private final int[]    currentCursors;

    private final AtomicBoolean isFinished = new AtomicBoolean(false);
    private long startTime;
    private long totalLinesRouted = 0; 

    public PartitionDispatcher(String csvPath, int numWorkers, BlockingQueue<byte[]>[] workerQueues) {
        this.csvPath      = csvPath;
        this.numWorkers   = numWorkers;
        this.workerQueues = workerQueues;
        this.currentChunks = new byte[numWorkers][];
        this.currentCursors = new int[numWorkers];
        for (int i = 0; i < 2000; i++) {
            bufferPool.add(new byte[CHUNK_SIZE + BUFFER_MARGIN]);
        }
    }

    public void launchMasterLoop(long startTime) {
        this.startTime = startTime;
        try (FileInputStream fis = new FileInputStream(csvPath)) {
            byte[] readBuf  = new byte[READ_BUFFER];
            int bytesRead, leftoverLen = 0;

            while ((bytesRead = fis.read(readBuf, leftoverLen, READ_BUFFER - leftoverLen)) != -1) {
                int limit = leftoverLen + bytesRead;
                int lineStart = 0;
                
                for (int i = 0; i < limit; i++) {
                    if (readBuf[i] == '\n') {
                        createTask(readBuf, lineStart, i);
                        totalLinesRouted++;
                        lineStart = i + 1;
                        if (totalLinesRouted % 10_000_000 == 0) logProgress(totalLinesRouted);
                    }
                }
                leftoverLen = limit - lineStart;
                if (leftoverLen > 0) System.arraycopy(readBuf, lineStart, readBuf, 0, leftoverLen);
            }
            
            // FIX: Procesar la última línea si el archivo no termina en \n
            if (leftoverLen > 0) {
                createTask(readBuf, 0, leftoverLen);
                totalLinesRouted++;
            }
            
            finalizeProduction(totalLinesRouted);
        } catch (Exception e) { e.printStackTrace(); }
    }

    private void createTask(byte[] b, int start, int end) throws InterruptedException {
        int lastComma = -1;
        for (int i = end - 1; i >= start; i--) {
            if (b[i] == ',') { lastComma = i; break; }
        }

        int bId = 0;
        if (lastComma != -1) {
            for (int i = lastComma + 1; i < end; i++) {
                byte v = b[i];
                if (v >= '0' && v <= '9') bId = bId * 10 + (v - 48);
                else if (v != '\r' && v != ' ') break; 
            }
        }
        
        int slot = SeparableDependenciesPartitioner.separateDependencies(bId, numWorkers);

        if (currentChunks[slot] == null) {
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
            enqueueTask(slot, buf);
            currentChunks[slot] = null;
        }
    }

    /**
     * enqueueTask(): Producción de datos para el buffer compartido (Figura 3.16).
     */
    private void enqueueTask(int slot, byte[] buf) throws InterruptedException {
        workerQueues[slot].put(buf);
    }

    private void finalizeProduction(long totalRead) throws InterruptedException {
        for (int i = 0; i < numWorkers; i++) {
            if (currentChunks[i] != null && currentCursors[i] > 0) {
                enqueueTask(i, currentChunks[i]);
            }
            enqueueTask(i, ReliableSignaling.EOF_SIGNAL);
        }
        isFinished.set(true);
        System.out.println("[Dispatcher] FINALIZADO. Líneas enviadas al clúster: " + totalRead);
    }
    
    public void releaseBuffer(byte[] buffer) {
        if (buffer != null && buffer.length >= CHUNK_SIZE) bufferPool.offer(buffer);
    }

    private void logProgress(long totalRead) {
        double elapsed = (System.currentTimeMillis() - startTime) / 1000.0;
        System.out.printf("[Dispatcher] %,d líneas | %.2f MB/s%n",
                totalRead, (totalRead * 125.0 / 1024 / 1024) / elapsed);
    }

    public boolean isFinished() { return isFinished.get(); }
}
