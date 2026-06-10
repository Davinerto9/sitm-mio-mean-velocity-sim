package co.sitm.worker.engine;

import MIO.RouteMonthStats;
import co.sitm.model.RouteMonthKey;
import co.sitm.protocol.ReliableSignaling;
import co.sitm.util.ByteEfficientParser;
import co.sitm.util.GeoConstants;
import co.sitm.util.SortBuffer;
import co.sitm.velocity.SegmentCalculator;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Implementación de la Tarea de Cómputo Independiente (Figura 3.13).
 * Una instancia por thread en el Thread Pool (Patrón 3.2.6).
 * 
 * Este componente es el CONSUMER (Figura 3.16) que ejecuta "processTask()".
 */
public final class IndependentComputationTask implements Runnable {

    private final BlockingQueue<byte[]> chunkQueue;
    private final Set<Integer> activeRoutes;
    private final AtomicLong sharedBytesCounter;
    private final AtomicLong sharedLinesCounter;

    // Estado local (Thread-local) - Sin contención (Patrón Fork/Join)
    private final Map<RouteMonthKey, double[]> localAggregation = new HashMap<>(4096);
    private final SortBuffer sortBuffer = new SortBuffer(50);
    private final SegmentCalculator calculator = SegmentCalculator.create();

    // Cache de mes para optimización mecánica
    private byte[] lastYmBytes = new byte[7];
    private String lastYmStr = null;

    // Acumuladores de progreso
    private long localBytes = 0L;
    private long localLines = 0L;
    private static final long FLUSH_INTERVAL = 50_000L;

    // Array reutilizable para índices de campos (Evita allocación por línea)
    private final int[] fieldIndices = new int[12];

    public IndependentComputationTask(BlockingQueue<byte[]> queue,
                                     Set<Integer> activeRoutes,
                                     AtomicLong bytesCounter,
                                     AtomicLong linesCounter) {
        this.chunkQueue = queue;
        this.activeRoutes = activeRoutes;
        this.sharedBytesCounter = bytesCounter;
        this.sharedLinesCounter = linesCounter;
    }

    @Override
    public void run() {
        try {
            while (true) {
                byte[] chunk = chunkQueue.take();
                
                // Pattern: Reliable Signaling (Termination)
                if (ReliableSignaling.isEOF(chunk)) break;

                // Pattern: Separable Dependencies - processTask(Task) (Figura 3.13)
                processTask(chunk);
                updateProgress(chunk.length);
            }
            flushFinal();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Implementación de processTask(Task) de la Figura 3.13.
     */
    private void processTask(byte[] chunk) {
        int lineStart = 0;
        final int len = chunk.length;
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
        // Pattern: Byte Efficient Parsing (Desacoplamiento de la mecánica de bytes)
        int commaCount = ByteEfficientParser.findFields(b, start, end, fieldIndices);
        
        if (commaCount < 11) return;

        try {
            // Índices de campos fijos según estructura SITM-MIO
            int lIdS = fieldIndices[7] + 1;
            int lIdE = fieldIndices[8];
            int lineId = co.sitm.util.FastCsvParser.parseFastInt(b, lIdS, lIdE);

            if (!activeRoutes.isEmpty() && !activeRoutes.contains(lineId)) return;

            int dStart = fieldIndices[10] + 1;
            int lastComma = fieldIndices[11];

            int busId = co.sitm.util.FastCsvParser.parseFastInt(b, lastComma + 1, end);
            double lat = co.sitm.util.FastCsvParser.parseFastLong(b, fieldIndices[4] + 1, fieldIndices[5]) / GeoConstants.COORD_SCALE;
            double lon = co.sitm.util.FastCsvParser.parseFastLong(b, fieldIndices[5] + 1, fieldIndices[6]) / GeoConstants.COORD_SCALE;
            long ts = ByteEfficientParser.parseTimestamp(b, dStart);
            
            // Reutilización de String de mes
            String ym;
            if (ByteEfficientParser.isSameMonth(b, dStart, lastYmBytes)) {
                ym = lastYmStr;
            } else {
                System.arraycopy(b, dStart, lastYmBytes, 0, 7);
                lastYmStr = new String(b, dStart, 7);
                ym = lastYmStr;
            }

            // Pattern: Sort Buffer para manejar desorden temporal
            SortBuffer.GpsRecord record = new SortBuffer.GpsRecord(ts, lat, lon, lineId, ym);
            List<SortBuffer.GpsRecord> ready = sortBuffer.addAndGetReady(busId, record);
            if (!ready.isEmpty()) accumulate(ready);

        } catch (Exception ignored) {}
    }

    private void accumulate(List<SortBuffer.GpsRecord> records) {
        SortBuffer.GpsRecord prev = records.get(0);
        for (int i = 1; i < records.size(); i++) {
            SortBuffer.GpsRecord curr = records.get(i);
            double[] res = calculator.calculateSegment(prev, curr);
            if (res != null) {
                RouteMonthKey key = new RouteMonthKey(curr.lineId, curr.yearMonth);
                double[] acc = localAggregation.computeIfAbsent(key, k -> new double[]{0.0, 0.0});
                acc[0] += res[0];
                acc[1] += 1.0;
            }
            prev = curr;
        }
    }

    private void updateProgress(int bytes) {
        localBytes += bytes;
        if (localLines >= FLUSH_INTERVAL) {
            sharedBytesCounter.addAndGet(localBytes);
            sharedLinesCounter.addAndGet(localLines);
            localBytes = 0L;
            localLines = 0L;
        }
    }

    private void flushFinal() {
        for (List<SortBuffer.GpsRecord> records : sortBuffer.flushAll().values()) {
            accumulate(records);
        }
        sharedBytesCounter.addAndGet(localBytes);
        sharedLinesCounter.addAndGet(localLines);
    }

    public Map<RouteMonthKey, double[]> getResults() {
        return localAggregation;
    }
}
