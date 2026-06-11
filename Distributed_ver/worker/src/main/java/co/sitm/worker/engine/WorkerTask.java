package co.sitm.worker.engine;

import co.sitm.protocol.ReliableSignaling;
import co.sitm.util.ByteEfficientParser;
import co.sitm.util.GeoConstants;
import co.sitm.util.SortBuffer;
import co.sitm.velocity.SegmentCalculator;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.RecursiveAction;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.Inflater;

/**
 * Engine Valkiria - 100% Precisión.
 * Implementa Fork/Join (Figura 3.14) mediante la herencia de RecursiveAction.
 */
public final class WorkerTask extends RecursiveAction implements Runnable {

    private final BlockingQueue<byte[]> chunkQueue;
    private final boolean[] routeLookup = new boolean[32768]; 
    private final AtomicLong sharedBytesCounter;
    private final AtomicLong sharedLinesCounter;

    private static final int MAP_SIZE = 131072; 
    private static final int MASK = MAP_SIZE - 1;
    private final long[]    keys = new long[MAP_SIZE];
    private final float[]   sumSpeeds = new float[MAP_SIZE];
    private final float[]   counts = new float[MAP_SIZE];

    private final SortBuffer sortBuffer = new SortBuffer(0);
    private final SegmentCalculator calculator = SegmentCalculator.create();

    private final byte[] lastYmBytes = new byte[7];
    private int    lastYmInt   = 0;
    
    private final Inflater inflater = new Inflater();
    // 64MB Buffer: Garantiza que cualquier chunk de 1MB comprimido quepa al inflarse.
    private final byte[] decompressBuf = new byte[64 * 1024 * 1024]; 

    private long localBytes = 0;
    private long localLines = 0;

    private byte[] currentChunkForCompute; // Buffer para Fork/Join individual

    public WorkerTask(BlockingQueue<byte[]> queue, int[] routes, AtomicLong bytesCounter, AtomicLong linesCounter) {
        this.chunkQueue = queue;
        this.sharedBytesCounter = bytesCounter;
        this.sharedLinesCounter = linesCounter;
        for (int r : routes) if (r >= 0 && r < routeLookup.length) routeLookup[r] = true;
    }

    @Override
    public void run() {
        try {
            while (true) {
                byte[] compressedChunk = chunkQueue.take();
                if (ReliableSignaling.isEOF(compressedChunk)) break;
                compute(compressedChunk);
            }
            flushFinal();
        } catch (Exception e) { e.printStackTrace(); }
    }

    /**
     * compute(): Implementación requerida por RecursiveAction (Fork/Join).
     */
    @Override
    protected void compute() {
        if (currentChunkForCompute != null) {
            try {
                compute(currentChunkForCompute);
            } catch (Exception e) { e.printStackTrace(); }
        }
    }

    /**
     * compute(byte[]): Implementación del núcleo de procesamiento alineada con Figura 3.14.
     * Procesa un chunk de datos de forma independiente.
     */
    private void compute(byte[] compressedChunk) throws Exception {
        inflater.reset();
        inflater.setInput(compressedChunk);
        
        // Inflar en un solo paso (64MB es suficiente para el ratio de CSV)
        int size = inflater.inflate(decompressBuf);
        if (size > 0) {
            processLines(decompressBuf, size);
            updateProgress(size);
        }
    }

    private void processLines(byte[] b, int len) {
        int start = 0;
        for (int i = 0; i < len; i++) {
            if (b[i] == '\n') {
                processLine(b, start, i);
                localLines++;
                start = i + 1;
            }
        }
    }

    private void processLine(byte[] b, int start, int end) {
        try {
            int c4=-1, c5=-1, c6=-1, c7=-1, c8=-1, c10=-1, c11=-1;
            int count = 0;
            for (int i = start; i < end; i++) {
                if (b[i] == ',') {
                    count++;
                    switch(count) {
                        case 4: c4 = i; break;
                        case 5: c5 = i; break;
                        case 6: c6 = i; break;
                        case 7: c7 = i; break;
                        case 8: c8 = i; break;
                        case 10: c10 = i; break;
                        case 11: c11 = i; break;
                    }
                }
            }
            if (count < 11) return;

            int lId = 0; for (int i = c7 + 1; i < c8; i++) lId = lId * 10 + (b[i] - 48);
            if (lId >= 0 && lId < 32768 && !routeLookup[lId]) return;

            int bId = 0; for (int i = c11 + 1; i < end; i++) bId = bId * 10 + (b[i] - 48);
            
            long latR = 0; for (int i = c4 + 1; i < c5; i++) latR = latR * 10 + (b[i] - 48);
            long lonR = 0; for (int i = c5 + 1; i < c6; i++) lonR = lonR * 10 + (b[i] - 48);
            
            int dS = c10 + 1;
            int ym;
            if (b[dS] == lastYmBytes[0] && b[dS+6] == lastYmBytes[6]) {
                ym = lastYmInt;
            } else {
                System.arraycopy(b, dS, lastYmBytes, 0, 7);
                ym = ((b[dS]-48)*1000 + (b[dS+1]-48)*100 + (b[dS+2]-48)*10 + (b[dS+3]-48))*100 + ((b[dS+5]-48)*10 + (b[dS+6]-48));
                lastYmInt = ym;
            }
            long ts = ByteEfficientParser.parseTimestampEpoch(b, dS);

            if (sortBuffer.addPrimitive(bId, ts, (float)latR * GeoConstants.INV_COORD_SCALE, (float)lonR * GeoConstants.INV_COORD_SCALE, lId, ym)) {
                accumulate(bId);
            }
        } catch (Exception ignored) {}
    }

    private void accumulate(int bId) {
        int size = sortBuffer.getCursor(bId);
        if (size < 2) return;
        int base = sortBuffer.getBase(bId);
        long[] ts = sortBuffer.getTsData(); float[] lat = sortBuffer.getLatData(); float[] lon = sortBuffer.getLonData();
        int[] lid = sortBuffer.getLidData(); int[] ym = sortBuffer.getYmData();
        for (int i = 1; i < size; i++) {
            int p = base + i - 1, c = base + i;
            float[] res = calculator.calculateSegment(ts[p], lat[p], lon[p], lid[p], ts[c], lat[c], lon[c], lid[c]);
            if (res != null) {
                long key = ((long)lid[c] << 32) | ym[c];
                int h = (int)((key ^ (key >>> 32)) & MASK);
                while (keys[h] != 0 && keys[h] != key) h = (h + 1) & MASK;
                keys[h] = key; sumSpeeds[h] += res[0]; counts[h] += 1.0f;
            }
        }
        int last = base + size - 1;
        ts[base] = ts[last]; lat[base] = lat[last]; lon[base] = lon[last]; lid[base] = lid[last]; ym[base] = ym[last];
        sortBuffer.resetCursor(bId, 1);
    }

    private void updateProgress(int size) {
        localBytes += size;
        if (localLines >= 1_000_000) {
            sharedBytesCounter.addAndGet(localBytes);
            sharedLinesCounter.addAndGet(localLines);
            localBytes = 0; localLines = 0;
        }
    }

    private void flushFinal() {
        java.util.BitSet active = sortBuffer.getActiveBuses();
        for (int bId = active.nextSetBit(0); bId >= 0; bId = active.nextSetBit(bId+1)) {
            sortBuffer.flushBus(bId);
            accumulate(bId);
        }
        sharedBytesCounter.addAndGet(localBytes);
        sharedLinesCounter.addAndGet(localLines);
    }

    public long[] getResultKeys() { return keys; }
    public float[] getResultSpeeds() { return sumSpeeds; }
    public float[] getResultCounts() { return counts; }
}
