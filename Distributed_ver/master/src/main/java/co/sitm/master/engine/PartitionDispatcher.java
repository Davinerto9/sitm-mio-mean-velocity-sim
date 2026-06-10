package co.sitm.master.engine;

import co.sitm.partition.SeparableDependenciesPartitioner;
import co.sitm.protocol.ReliableSignaling;
import co.sitm.util.FastCsvParser;

import java.io.*;
import java.util.Arrays;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Dispatcher Optimizado: Vuelve a la velocidad de disco pura.
 * Delega la compresión a los hilos de red para no bloquear la lectura.
 */
public class PartitionDispatcher {

    private static final int BUFFER_MARGIN = 8192;
    private static final int READ_BUFFER   = 4 * 1024 * 1024;

    private final String               csvPath;
    private final int                  numWorkers;
    private final BlockingQueue<byte[]>[] workerQueues;

    private final byte[][] chunkBuffers;
    private final int[]    chunkCursors;

    private final AtomicBoolean isFinished = new AtomicBoolean(false);
    private long startTime;

    public PartitionDispatcher(String csvPath, int numWorkers,
                               BlockingQueue<byte[]>[] workerQueues) {
        this.csvPath      = csvPath;
        this.numWorkers   = numWorkers;
        this.workerQueues = workerQueues;
        this.chunkBuffers = new byte[numWorkers][ReliableSignaling.GUARANTEED_CHUNK_SIZE + BUFFER_MARGIN];
        this.chunkCursors = new int[numWorkers]; 
    }

    public void start(long startTime) {
        this.startTime = startTime;
        try (FileInputStream fis = new FileInputStream(csvPath)) {
            byte[] readBuf  = new byte[READ_BUFFER];
            byte[] lineBuf  = new byte[8192];
            int    linePos  = 0, bytesRead;
            long   totalRead = 0;

            while ((bytesRead = fis.read(readBuf)) != -1) {
                for (int i = 0; i < bytesRead; i++) {
                    byte b = readBuf[i];
                    if (b == '\n' || b == '\r') {
                        if (linePos > 0) {
                            routeLine(lineBuf, linePos);
                            totalRead++;
                            linePos = 0;
                            logProgress(totalRead);
                        }
                    } else if (linePos < lineBuf.length) {
                        lineBuf[linePos++] = b;
                    }
                }
            }
            finalizeProduction(totalRead);
        } catch (Exception e) { e.printStackTrace(); }
    }

    private void routeLine(byte[] line, int len) throws InterruptedException {
        int lastComma = -1;
        for (int i = len - 1; i >= 0; i--) if (line[i] == ',') { lastComma = i; break; }
        if (lastComma == -1) return;

        int busId = FastCsvParser.parseFastInt(line, lastComma + 1, len);
        int slot  = SeparableDependenciesPartitioner.separateDependencies(busId, numWorkers);

        byte[] buf = chunkBuffers[slot];
        int    cur = chunkCursors[slot];
        System.arraycopy(line, 0, buf, cur, len);
        cur += len;
        buf[cur++] = '\n';
        chunkCursors[slot] = cur;

        if (cur >= ReliableSignaling.GUARANTEED_CHUNK_SIZE) {
            flushBuffer(slot);
        }
    }

    private void flushBuffer(int slot) throws InterruptedException {
        int cur = chunkCursors[slot];
        if (cur == 0) return;
        
        // Enviamos el chunk crudo a la cola. La compresión se hará en paralelo en pullChunk.
        workerQueues[slot].put(Arrays.copyOf(chunkBuffers[slot], cur));
        chunkCursors[slot] = 0;
    }

    private void finalizeProduction(long totalRead) throws InterruptedException {
        for (int i = 0; i < numWorkers; i++) {
            flushBuffer(i);
            workerQueues[i].put(ReliableSignaling.EOF_SIGNAL);
        }
        isFinished.set(true);
        System.out.println("[Dispatcher] Lectura completa. Total: " + totalRead);
    }

    private void logProgress(long totalRead) {
        if (totalRead % 10_000_000 == 0) {
            double elapsed = (System.currentTimeMillis() - startTime) / 1000.0;
            System.out.printf("[Dispatcher] %,d líneas | %.2f MB/s%n",
                    totalRead, (totalRead * 120.0 / 1024 / 1024) / elapsed);
        }
    }

    public boolean isFinished() { return isFinished.get(); }
}
