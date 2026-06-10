package co.sitm.util;

/**
 * Utilidad de ultra-alto rendimiento para el motor distribuido.
 */
public final class ByteEfficientParser {

    /**
     * Parsea un timestamp "YYYY-MM-DD HH:MM:SS" a milisegundos epoch UTC.
     * OPTIMIZACIÓN EXTREMA: Cero creación de objetos. Puro cálculo matemático.
     */
    public static long parseTimestampEpoch(byte[] b, int s) {
        int year = (b[s]-48)*1000 + (b[s+1]-48)*100 + (b[s+2]-48)*10 + (b[s+3]-48);
        int mon  = (b[s+5]-48)*10  + (b[s+6]-48);
        int day  = (b[s+8]-48)*10  + (b[s+9]-48);
        int hh   = (b[s+11]-48)*10 + (b[s+12]-48);
        int mm   = (b[s+14]-48)*10 + (b[s+15]-48);
        int ss   = (b[s+17]-48)*10 + (b[s+18]-48);

        if (mon <= 2) {
            mon += 12;
            year--;
        }
        long era = (year >= 0 ? year : year - 399) / 400;
        int yoe = (int) (year - era * 400);
        int doy = (153 * mon - 457) / 5 + day - 1;
        int doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        long days = era * 146097 + doe - 719468;
        
        return (days * 86400 + hh * 3600 + mm * 60 + ss) * 1000;
    }

    public static boolean isSameMonth(byte[] b, int s, byte[] lastYm) {
        if (lastYm == null) return false;
        return b[s] == lastYm[0] && b[s+1] == lastYm[1] && b[s+2] == lastYm[2] && 
               b[s+3] == lastYm[3] && b[s+5] == lastYm[5] && b[s+6] == lastYm[6];
    }
}
