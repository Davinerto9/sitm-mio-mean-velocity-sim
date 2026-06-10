package co.sitm.util;

public final class FastCsvParser {

    private FastCsvParser() {}

    // ── Operaciones sobre byte[] ────────────────────────────────────────────
    // Usadas por el Master (ciclo caliente de lectura del disco)

    /**
     * Parsea un int desde un segmento de byte[].
     * Salta espacios y comillas iniciales. IDs del MIO nunca son negativos,
     * pero se mantiene el soporte para no romper columnas con signo.
     */
    public static int parseFastInt(byte[] b, int start, int end) {
        int i = start;
        // trim: espacios y comillas — ocurre rara vez, no penaliza el caso común
        while (i < end && (b[i] == ' ' || b[i] == '"')) i++;
        if (i >= end) return 0;

        boolean neg = b[i] == '-';
        if (neg) i++;

        int res = 0;
        while (i < end) {
            int d = b[i] - '0';
            if (d < 0 || d > 9) break;  // corta en coma, espacio o comilla de cierre
            res = res * 10 + d;
            i++;
        }
        return neg ? -res : res;
    }

    /**
     * Parsea un long desde un segmento de byte[].
     * Usado para coordenadas crudas (lat/lon × 10^7).
     */
    public static long parseFastLong(byte[] b, int start, int end) {
        int i = start;
        while (i < end && (b[i] == ' ' || b[i] == '"')) i++;
        if (i >= end) return 0L;

        boolean neg = b[i] == '-';
        if (neg) i++;

        long res = 0L;
        while (i < end) {
            int d = b[i] - '0';
            if (d < 0 || d > 9) break;
            res = res * 10 + d;
            i++;
        }
        return neg ? -res : res;
    }

    // ── Operaciones sobre String ────────────────────────────────────────────
    // Usadas por los Workers (las líneas ya llegaron como String vía Ice)

    /**
     * Parsea un int desde un segmento de String.
     * Misma semántica que la versión byte[].
     */
    public static int parseFastInt(String s, int start, int end) {
        int i = start;
        while (i < end && (s.charAt(i) == ' ' || s.charAt(i) == '"')) i++;
        if (i >= end) return 0;

        boolean neg = s.charAt(i) == '-';
        if (neg) i++;

        int res = 0;
        while (i < end) {
            int d = s.charAt(i) - '0';
            if (d < 0 || d > 9) break;
            res = res * 10 + d;
            i++;
        }
        return neg ? -res : res;
    }

    /**
     * Parsea un long desde un segmento de String.
     */
    public static long parseFastLong(String s, int start, int end) {
        int i = start;
        while (i < end && (s.charAt(i) == ' ' || s.charAt(i) == '"')) i++;
        if (i >= end) return 0L;

        boolean neg = s.charAt(i) == '-';
        if (neg) i++;

        long res = 0L;
        while (i < end) {
            int d = s.charAt(i) - '0';
            if (d < 0 || d > 9) break;
            res = res * 10 + d;
            i++;
        }
        return neg ? -res : res;
    }
}
