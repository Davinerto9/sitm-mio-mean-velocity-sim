package co.sitm.util;

import java.time.LocalDateTime;
import java.time.ZoneOffset;

/**
 * Utilidad técnica para el procesamiento de alta velocidad.
 * Permite que los Workers ejecuten "processTask()" sin la penalización 
 * de creación masiva de objetos para 800M de registros.
 */
public final class ByteEfficientParser {

    /**
     * Extrae campos en una sola pasada sobre el buffer de bytes.
     * Mantiene el rendimiento mecánico del sistema.
     */
    public static int findFields(byte[] b, int start, int end, int[] indices) {
        int commaCount = 0;
        for (int i = start; i < end; i++) {
            if (b[i] == ',') {
                commaCount++;
                if (commaCount < indices.length) {
                    indices[commaCount] = i;
                }
            }
        }
        return commaCount;
    }

    /**
     * Parsea timestamp directo desde byte[] (ASCII manipulation).
     * Evita el overhead de instanciación de Strings.
     */
    public static long parseTimestamp(byte[] b, int s) {
        int y  = (b[s  ] - 48) * 1000 + (b[s+1] - 48) * 100
               + (b[s+2] - 48) * 10   + (b[s+3] - 48);
        int mo = (b[s+5] - 48) * 10   + (b[s+6] - 48);
        int d  = (b[s+8] - 48) * 10   + (b[s+9] - 48);
        int hh = (b[s+11]- 48) * 10   + (b[s+12]- 48);
        int mm = (b[s+14]- 48) * 10   + (b[s+15]- 48);
        int ss = (b[s+17]- 48) * 10   + (b[s+18]- 48);
        
        return LocalDateTime.of(y, mo, d, hh, mm, ss)
                   .toInstant(ZoneOffset.UTC)
                   .toEpochMilli();
    }

    /**
     * Verificación de cambio de mes por comparación de bytes.
     */
    public static boolean isSameMonth(byte[] b, int s, byte[] lastYm) {
        if (lastYm == null) return false;
        return b[s]   == lastYm[0] && b[s+1] == lastYm[1] &&
               b[s+2] == lastYm[2] && b[s+3] == lastYm[3] &&
               b[s+5] == lastYm[5] && b[s+6] == lastYm[6];
    }
}
