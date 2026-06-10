package co.sitm.master.engine;

import co.sitm.partition.SeparableDependenciesPartitioner;
import co.sitm.protocol.ReliableSignaling;
import co.sitm.util.FastCsvParser;

import java.io.*;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * PartitionDispatcher de Clase Mundial.
 * Implementa el patrón Producer-Consumer con un Buffer Pool infinito.
 */
public class PartitionDispatcher {

    private static final int BUFFER_MARGIN = 16384;
    private static final int READ_BUFFER   = 8 * 1024 * 1024; // 8MB para aprovechar bus PCIe/NVMe
    private static final int CHUNK_SIZE    = ReliableSignaling.GUARANTEED_CHUNK_SIZE;

    private final String               csvPath;
    private final int                  numWorkers;
    private final BlockingQueue<byte[]>[] workerQueues;

    // Pool de Buffers para reciclaje de memoria
    private final BlockingQueue<byte[]> bufferPool = new LinkedBlockingQueue<>();
    private final byte[][] currentChunks;
    private final int[]    currentCursors;

    private final AtomicBoolean isFinished = new AtomicBoolean(false);
    private long startTime;

    public PartitionDispatcher(String csvPath, int numWorkers, BlockingQueue<byte[]>[] workerQueues) {
        this.csvPath = csvPath;
        this.numWorkers = numWorkers;
        this.workerQueues = workerQueues;
        this.currentChunks = new byte[numWorkers][];
        this.currentCursors = new int[numWorkers];
        
        // Pre-allocar 1.5 GB de buffers para evitar pausas del GC
        for (int i = 0; i < 1500; i++) {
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
                        int len = i - lineStart;
                        if (len > 0) {
                            routeLine(readBuf, lineStart, len);
                            totalRead++;
                        }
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

    private void routeLine(byte[] line, int start, int len) throws InterruptedException {
        int lastComma = -1;
        for (int i = start + len - 1; i >= start; i--) {
            if (line[i] == ',') { lastComma = i; break; }
        }
        if (lastComma == -1) return;

        int busId = FastCsvParser.parseFastInt(line, lastComma + 1, start + len);
        int slot = SeparableDependenciesPartitioner.separateDependencies(busId, numWorkers);

        if (currentChunks[slot] == null) {
            currentChunks[slot] = bufferPool.take();
            currentCursors[slot] = 0;
        }

        byte[] buf = currentChunks[slot];
        int cur = currentCursors[slot];
        System.arraycopy(line, start, buf, cur, len);
        cur += len;
        buf[cur++] = '\n';
        currentCursors[slot] = cur;

        if (cur >= CHUNK_SIZE) {
            workerQueues[slot].put(buf);
            currentChunks[slot] = null;
        }
    }

    private void finalizeProduction(long totalRead) throws InterruptedException {
        for (int i = 0; i < numWorkers; i++) {
            if (currentChunks[i] != null && currentCursors[i] > 0) workerQueues[i].put(currentChunks[i]);
            workerQueues[i].put(ReliableSignaling.EOF_SIGNAL);
        }
        isFinished.set(true);
        System.out.println("[Dispatcher] FINALIZADO. Líneas: " + totalRead);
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
