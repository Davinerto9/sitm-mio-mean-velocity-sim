package co.sitm.worker.engine;

import co.sitm.protocol.ReliableSignaling;
import co.sitm.util.ByteEfficientParser;
import co.sitm.util.GeoConstants;
import co.sitm.util.SortBuffer;
import co.sitm.velocity.SegmentCalculator;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.Inflater;

/**
 * Engine Valkiria - Zero-Wait Edition.
 * Optimizado para consumir ráfagas de datos instantáneas.
 */
public final class IndependentComputationTask implements Runnable {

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
    private final byte[] decompressBuf = new byte[ReliableSignaling.GUARANTEED_CHUNK_SIZE * 8];
    private final int[] fO = new int[16]; 

    private long localBytes = 0;
    private long localLines = 0;

    public IndependentComputationTask(BlockingQueue<byte[]> queue, int[] routes, AtomicLong bytesCounter, AtomicLong linesCounter) {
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

                inflater.reset();
                inflater.setInput(compressedChunk);
                int size = 0;
                try { size = inflater.inflate(decompressBuf); } catch (Exception e) { continue; }
                
                processChunkFastScan(decompressBuf, size);
                updateProgress(size);
            }
            flushFinal();
        } catch (Exception e) {}
    }

    /**
     * Fast Scan: Identifica solo las comas necesarias para la lógica.
     */
    private void processChunkFastScan(byte[] b, int len) {
        int start = 0;
        int cC = 0;
        for (int i = 0; i < len; i++) {
            byte v = b[i];
            if (v == ',') {
                if (++cC < 15) fO[cC] = i;
            } else if (v == '\n') {
                if (cC >= 11) {
                    processLineRaw(b, start, i, cC);
                    localLines++;
                }
                start = i + 1;
                cC = 0;
            }
        }
    }

    private void processLineRaw(byte[] b, int start, int end, int cC) {
        try {
            // lineId
            int lId = 0;
            for (int i = fO[7] + 1; i < fO[8]; i++) lId = lId * 10 + (b[i] - 48);
            if (lId >= 0 && lId < 32768 && !routeLookup[lId]) return;

            // busId
            int bId = 0;
            for (int i = fO[cC] + 1; i < end; i++) bId = bId * 10 + (b[i] - 48);
            
            // Lat/Lon
            long latR = 0; for (int i = fO[4] + 1; i < fO[5]; i++) latR = latR * 10 + (b[i] - 48);
            long lonR = 0; for (int i = fO[5] + 1; i < fO[6]; i++) lonR = lonR * 10 + (b[i] - 48);
            
            int dS = fO[10] + 1;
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
        if (localLines >= 500_000) {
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
