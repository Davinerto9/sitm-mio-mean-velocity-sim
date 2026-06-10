package co.sitm.worker;

import co.sitm.model.RouteMonthKey;
import co.sitm.util.FastCsvParser;
import co.sitm.util.GeoConstants;
import co.sitm.util.SortBuffer;
import co.sitm.velocity.SegmentCalculator;

import java.util.*;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Runnable del Thread Pool local de cada Worker node.
 * Una instancia por thread — sin estado compartido excepto la cola de entrada
 * y los contadores AtomicLong para el logger de progreso.
 *
 * OPTIMIZACIONES vs versión anterior:
 * 1. SegmentCalculator con buffer reutilizable — cero allocaciones por segmento válido.
 * 2. Cache de yearMonth: si el prefijo YYYY-MM no cambió, reutiliza el String anterior.
 * 3. Acumulación local de bytes/líneas — AtomicLong solo se toca cada 50k líneas.
 * 4. processChunk opera sobre byte[] sin convertir a String — String solo se crea
 *    al construir RouteMonthKey, y solo cuando el mes cambia.
 */
public final class VelocityWorker implements Runnable {

    public static final byte[] EOF_SIGNAL = new byte[0];

    private final BlockingQueue<byte[]>        chunkQueue;
    private final Set<Integer>                 activeRoutes;
    private final AtomicLong                   sharedBytesCounter;
    private final AtomicLong                   sharedLinesCounter;

    // Estado por instancia — sin contención
    private final Map<RouteMonthKey, double[]> localAggregation = new HashMap<>(4096);
    private final SortBuffer                   sortBuffer        = new SortBuffer(50);
    private final SegmentCalculator            calculator        = SegmentCalculator.create();

    // Cache de yearMonth — evita substring cuando el mes no cambia
    // (el 99% de líneas consecutivas tienen el mismo mes)
    private byte[] lastYmBytes = new byte[7]; // "YYYY-MM"
    private String lastYmStr   = null;

    // Acumuladores locales para reducir contención en AtomicLong
    private long localBytes = 0L;
    private long localLines = 0L;
    private static final long FLUSH_INTERVAL = 50_000L;

    public VelocityWorker(BlockingQueue<byte[]> queue,
                          Set<Integer> activeRoutes,
                          AtomicLong bytesCounter,
                          AtomicLong linesCounter) {
        this.chunkQueue         = queue;
        this.activeRoutes       = activeRoutes;
        this.sharedBytesCounter = bytesCounter;
        this.sharedLinesCounter = linesCounter;
    }

    @Override
    public void run() {
        try {
            while (true) {
                byte[] chunk = chunkQueue.take();
                if (chunk == EOF_SIGNAL || chunk.length == 0) break;
                processChunk(chunk);
                localBytes += chunk.length;
                // Flush contadores compartidos cada FLUSH_INTERVAL líneas
                if (localLines >= FLUSH_INTERVAL) {
                    sharedBytesCounter.addAndGet(localBytes);
                    sharedLinesCounter.addAndGet(localLines);
                    localBytes = 0L;
                    localLines = 0L;
                }
            }
            // Flush final de contadores y sort buffer
            sharedBytesCounter.addAndGet(localBytes);
            sharedLinesCounter.addAndGet(localLines);
            flushSortBuffer();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ── Procesamiento de chunk ─────────────────────────────────────────────

    private void processChunk(byte[] chunk) {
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
        // Línea final sin \n (último chunk puede no terminar en newline)
        if (lineStart < len) {
            processLine(chunk, lineStart, len);
            localLines++;
        }
    }

    private void processLine(byte[] b, int start, int end) {
        // Búsqueda de comas en una sola pasada — mismos índices que versión concurrente
        int commaCount = 0, lastComma = -1;
        int latS = -1, latE = -1, lonS = -1, lonE = -1;
        int lIdS = -1, lIdE = -1, dStart = -1, dEnd = -1;

        for (int i = start; i < end; i++) {
            if (b[i] == ',') {
                commaCount++;
                switch (commaCount) {
                    case 4:  latS  = i + 1; break;
                    case 5:  latE  = i; lonS = i + 1; break;
                    case 6:  lonE  = i; break;
                    case 7:  lIdS  = i + 1; break;
                    case 8:  lIdE  = i; break;
                    case 10: dStart = i + 1; break;
                    case 11: dEnd   = i; break;
                }
                lastComma = i;
            }
        }

        if (lIdS < 0 || lIdE < 0 || dStart < 0 || dEnd < 0 || lastComma < 0) return;
        if (dEnd - dStart < 19) return; // "YYYY-MM-DD HH:MM:SS" mínimo

        try {
            int lineId = FastCsvParser.parseFastInt(b, lIdS, lIdE);
            if (!activeRoutes.isEmpty() && !activeRoutes.contains(lineId)) return;

            int    busId  = FastCsvParser.parseFastInt(b, lastComma + 1, end);
            double lat    = FastCsvParser.parseFastLong(b, latS, latE) / GeoConstants.COORD_SCALE;
            double lon    = FastCsvParser.parseFastLong(b, lonS, lonE) / GeoConstants.COORD_SCALE;
            long   ts     = parseTimestamp(b, dStart);
            String ym     = yearMonth(b, dStart);

            SortBuffer.GpsRecord record = new SortBuffer.GpsRecord(ts, lat, lon, lineId, ym);
            List<SortBuffer.GpsRecord> ready = sortBuffer.addAndGetReady(busId, record);
            if (!ready.isEmpty()) accumulateVelocities(ready);

        } catch (Exception ignored) {}
    }

    // ── Helpers ───────────────────────────────────────────────────────────

    /**
     * Parsea timestamp directo desde byte[] sin crear String.
     * Formato esperado: "YYYY-MM-DD HH:MM:SS" en posición dStart.
     */
    private static long parseTimestamp(byte[] b, int s) {
        int y  = (b[s  ] - '0') * 1000 + (b[s+1] - '0') * 100
               + (b[s+2] - '0') * 10   + (b[s+3] - '0');
        int mo = (b[s+5] - '0') * 10   + (b[s+6] - '0');
        int d  = (b[s+8] - '0') * 10   + (b[s+9] - '0');
        int hh = (b[s+11]- '0') * 10   + (b[s+12]- '0');
        int mm = (b[s+14]- '0') * 10   + (b[s+15]- '0');
        int ss = (b[s+17]- '0') * 10   + (b[s+18]- '0');
        return java.time.LocalDateTime.of(y, mo, d, hh, mm, ss)
                   .toInstant(java.time.ZoneOffset.UTC)
                   .toEpochMilli();
    }

    /**
     * Devuelve el String "YYYY-MM" reutilizando el anterior si los 7 bytes
     * no cambiaron. El 99% de líneas consecutivas tienen el mismo mes.
     */
    private String yearMonth(byte[] b, int s) {
        if (lastYmStr != null
                && b[s]   == lastYmBytes[0] && b[s+1] == lastYmBytes[1]
                && b[s+2] == lastYmBytes[2] && b[s+3] == lastYmBytes[3]
                && b[s+5] == lastYmBytes[5] && b[s+6] == lastYmBytes[6]) {
            return lastYmStr; // reutiliza — cero allocación
        }
        // Mes nuevo: copiar bytes y crear String solo una vez
        System.arraycopy(b, s, lastYmBytes, 0, 7);
        lastYmStr = new String(b, s, 7);
        return lastYmStr;
    }

    private void accumulateVelocities(List<SortBuffer.GpsRecord> records) {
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

    private void flushSortBuffer() {
        for (List<SortBuffer.GpsRecord> records : sortBuffer.flushAll().values()) {
            accumulateVelocities(records);
        }
    }

    public Map<RouteMonthKey, double[]> getResults() { return localAggregation; }
}
