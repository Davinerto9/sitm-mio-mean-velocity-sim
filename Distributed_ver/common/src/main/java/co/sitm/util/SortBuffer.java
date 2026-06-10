package co.sitm.util;

import java.util.*;

/**
 * Buffer de reordenamiento por busId.
 *
 * PROBLEMA: Los registros GPS llegan fuera de orden temporal en el CSV.
 *   bus=42 @ 10:00am → bus=42 @ 08:00am
 *   Sin corrección, dt = 8am - 10am = negativo → segmento descartado.
 *
 * SOLUCIÓN: Acumular N registros por bus y ordenarlos por timestamp
 * antes de calcular segmentos. N=50 es suficiente para absorber el
 * desorden típico de un sistema GPS con buffer de ~30 s.
 *
 * OPTIMIZACIÓN vs TreeMap:
 *   - Array fijo por bus: cero allocaciones en el camino caliente.
 *   - Arrays.sort() en flush: O(n log n) solo al vaciar, no por inserción.
 *   - int[] para posiciones del cursor: evita boxing de Integer.
 */
public final class SortBuffer {

    // ── GpsRecord ──────────────────────────────────────────────────────────
    public static final class GpsRecord {
        public final long   ts;
        public final double lat;
        public final double lon;
        public final int    lineId;
        public final String yearMonth; // "YYYY-MM" — ya extraído antes de entrar al buffer

        public GpsRecord(long ts, double lat, double lon, int lineId, String yearMonth) {
            this.ts        = ts;
            this.lat       = lat;
            this.lon       = lon;
            this.lineId    = lineId;
            this.yearMonth = yearMonth;
        }
    }

    // Comparador estático reutilizable — evita lambda allocation en cada sort
    private static final Comparator<GpsRecord> BY_TS =
            Comparator.comparingLong(r -> r.ts);

    // ── Estado interno ─────────────────────────────────────────────────────
    // Array circular por busId: GpsRecord[flushThreshold]
    // cursor[busId] = número de elementos actuales en ese bus
    private final int                       flushThreshold;
    private final Map<Integer, GpsRecord[]> buffers = new HashMap<>(10_000);
    private final Map<Integer, Integer>     cursors = new HashMap<>(10_000);

    public SortBuffer(int flushThreshold) {
        this.flushThreshold = flushThreshold;
    }

    /**
     * Añade un registro para el bus dado.
     * Devuelve una lista ordenada por timestamp si el buffer está lleno,
     * o Collections.emptyList() si aún no hay suficientes registros.
     *
     * El último registro de la lista se re-inserta como "ancla" para
     * mantener la continuidad en el siguiente cálculo de segmento.
     */
    public List<GpsRecord> addAndGetReady(int busId, GpsRecord record) {
        GpsRecord[] buf = buffers.computeIfAbsent(busId, k -> new GpsRecord[flushThreshold]);
        int pos = cursors.getOrDefault(busId, 0);

        buf[pos] = record;
        pos++;

        if (pos < flushThreshold) {
            cursors.put(busId, pos);
            return Collections.emptyList();
        }

        // Buffer lleno: ordenar y vaciar
        Arrays.sort(buf, 0, pos, BY_TS);
        List<GpsRecord> ready = new ArrayList<>(pos);
        for (int i = 0; i < pos; i++) ready.add(buf[i]);

        // Re-anclar el último para continuidad
        buf[0] = buf[pos - 1];
        cursors.put(busId, 1);

        return ready;
    }

    /**
     * Vacía todos los buffers pendientes al finalizar el chunk.
     * Cada bus devuelve sus registros ordenados por timestamp.
     */
    public Map<Integer, List<GpsRecord>> flushAll() {
        Map<Integer, List<GpsRecord>> result = new HashMap<>(buffers.size());

        for (Map.Entry<Integer, GpsRecord[]> entry : buffers.entrySet()) {
            int busId = entry.getKey();
            int pos   = cursors.getOrDefault(busId, 0);
            if (pos == 0) continue;

            GpsRecord[] buf = entry.getValue();
            Arrays.sort(buf, 0, pos, BY_TS);

            List<GpsRecord> list = new ArrayList<>(pos);
            for (int i = 0; i < pos; i++) list.add(buf[i]);
            result.put(busId, list);
        }

        buffers.clear();
        cursors.clear();
        return result;
    }
}
