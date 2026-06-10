package co.sitm.worker.engine;

import co.sitm.protocol.ReliableSignaling;
import co.sitm.util.ByteEfficientParser;
import co.sitm.util.GeoConstants;
import co.sitm.util.SortBuffer;
import co.sitm.velocity.SegmentCalculator;

import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.Inflater;

/**
 * Task del Worker 100% PRIMITIVA.
 * Cero creación de objetos (Strings/Keys) en el bucle principal.
 */
public final class IndependentComputationTask implements Runnable {

    private final BlockingQueue<byte[]> chunkQueue;
    private final Set<Integer> activeRoutes;
    private final AtomicLong sharedBytesCounter;
    private final AtomicLong sharedLinesCounter;

    // Tabla Hash Primitiva (Open Addressing) - Cero HashMaps de objetos
    private static final int MAP_SIZE = 16384; 
    private final long[]    keys = new long[MAP_SIZE];
    private final float[]   sumSpeeds = new float[MAP_SIZE];
    private final float[]   counts = new float[MAP_SIZE];

    private final SortBuffer sortBuffer = new SortBuffer(50);
    private final SegmentCalculator calculator = SegmentCalculator.create();

    private byte[] lastYmBytes = new byte[7];
    private int    lastYmInt   = 0;
    
    private final Inflater inflater = new Inflater();
    private final byte[] decompressBuf = new byte[ReliableSignaling.GUARANTEED_CHUNK_SIZE * 4];

    private long localBytes = 0L;
    private long localLines = 0L;
    private static final long FLUSH_INTERVAL = 100_000L;
    private final int[] fieldIndices = new int[12];

    public IndependentComputationTask(BlockingQueue<byte[]> queue, Set<Integer> activeRoutes, AtomicLong bytesCounter, AtomicLong linesCounter) {
        this.chunkQueue = queue;
        this.activeRoutes = activeRoutes;
        this.sharedBytesCounter = bytesCounter;
        this.sharedLinesCounter = linesCounter;
    }

    @Override
    public void run() {
        try {
            while (true) {
                byte[] compressedChunk = chunkQueue.take();
                if (ReliableSignaling.isEOF(compressedChunk)) break;

                inflater.reset();
                inflater.setInput(compressedChunk);
                int decompressedSize = inflater.inflate(decompressBuf);
                
                processTask(decompressBuf, decompressedSize);
                updateProgress(decompressedSize);
            }
            flushFinal();
        } catch (Exception e) { e.printStackTrace(); }
    }

    private void processTask(byte[] chunk, int len) {
        int lineStart = 0;
        for (int i = 0; i < len; i++) {
            if (chunk[i] == '\n') {
                if (i > lineStart) {
                    processLine(chunk, lineStart, i);
                    localLines++;
                }
                lineStart = i + 1;
            }
        }
    }

    private void processLine(byte[] b, int start, int end) {
        int commaCount = ByteEfficientParser.findFields(b, start, end, fieldIndices);
        if (commaCount < 11) return;

        try {
            int lineId = co.sitm.util.FastCsvParser.parseFastInt(b, fieldIndices[7] + 1, fieldIndices[8]);
            if (!activeRoutes.isEmpty() && !activeRoutes.contains(lineId)) return;

            int dStart = fieldIndices[10] + 1;
            int busId = co.sitm.util.FastCsvParser.parseFastInt(b, fieldIndices[11] + 1, end);
            
            double lat = co.sitm.util.FastCsvParser.parseFastLong(b, fieldIndices[4] + 1, fieldIndices[5]) / GeoConstants.COORD_SCALE;
            double lon = co.sitm.util.FastCsvParser.parseFastLong(b, fieldIndices[5] + 1, fieldIndices[6]) / GeoConstants.COORD_SCALE;
            long ts = ByteEfficientParser.parseTimestamp(b, dStart);
            
            int ymInt;
            if (ByteEfficientParser.isSameMonth(b, dStart, lastYmBytes)) {
                ymInt = lastYmInt;
            } else {
                System.arraycopy(b, dStart, lastYmBytes, 0, 7);
                ymInt = ((b[dStart] - 48) * 1000 + (b[dStart+1] - 48) * 100 + (b[dStart+2] - 48) * 10 + (b[dStart+3] - 48)) * 100
                        + ((b[dStart+5] - 48) * 10 + (b[dStart+6] - 48));
                lastYmInt = ymInt;
            }

            if (sortBuffer.addPrimitive(busId, ts, lat, lon, lineId, ymInt)) {
                accumulatePrimitive(busId);
            }

        } catch (Exception ignored) {}
    }

    private void accumulatePrimitive(int busId) {
        int size = sortBuffer.getCursor(busId);
        if (size < 2) return;

        long[] ts = sortBuffer.getTs(busId);
        double[] lat = sortBuffer.getLat(busId);
        double[] lon = sortBuffer.getLon(busId);
        int[] lid = sortBuffer.getLid(busId);
        int[] ym = sortBuffer.getYm(busId);

        for (int i = 1; i < size; i++) {
            double[] res = calculator.calculateSegment(ts[i-1], lat[i-1], lon[i-1], lid[i-1], ts[i], lat[i], lon[i], lid[i]);
            if (res != null) {
                // Clave long compuesta: CERO Strings.
                long key = ((long)lid[i] << 32) | ym[i];
                putResult(key, (float)res[0]);
            }
        }
        
        ts[0] = ts[size-1]; lat[0] = lat[size-1]; lon[0] = lon[size-1];
        lid[0] = lid[size-1]; ym[0] = ym[size-1];
        sortBuffer.resetCursor(busId, 1);
    }

    private void putResult(long key, float speed) {
        int h = (int)((key ^ (key >>> 32)) & (MAP_SIZE - 1));
        while (keys[h] != 0 && keys[h] != key) {
            h = (h + 1) & (MAP_SIZE - 1);
        }
        keys[h] = key;
        sumSpeeds[h] += speed;
        counts[h] += 1.0f;
    }

    private void updateProgress(int bytes) {
        localBytes += bytes;
        if (localLines >= FLUSH_INTERVAL) {
            sharedBytesCounter.addAndGet(localBytes);
            sharedLinesCounter.addAndGet(localLines);
            localBytes = 0L; localLines = 0L;
        }
    }

    private void flushFinal() {
        for (int busId : sortBuffer.getActiveBuses()) {
            sortBuffer.flushBus(busId);
            accumulatePrimitive(busId);
        }
        sharedBytesCounter.addAndGet(localBytes);
        sharedLinesCounter.addAndGet(localLines);
    }

    public long[] getResultKeys() { return keys; }
    public float[] getResultSpeeds() { return sumSpeeds; }
    public float[] getResultCounts() { return counts; }
}
