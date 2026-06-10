package co.sitm.util;

public class FastCsvParser {
    
    public static int parseFastInt(byte[] b, int start, int end) {
        int res = 0;
        boolean neg = false;
        int i = start;
        while (i < end && (b[i] == ' ' || b[i] == '"')) i++;
        if (i < end && b[i] == '-') { neg = true; i++; }
        while (i < end && b[i] >= '0' && b[i] <= '9') {
            res = res * 10 + (b[i] - '0');
            i++;
        }
        return neg ? -res : res;
    }

    public static long parseFastLong(byte[] b, int start, int end) {
        long res = 0;
        boolean neg = false;
        int i = start;
        while (i < end && (b[i] == ' ' || b[i] == '"')) i++;
        if (i < end && b[i] == '-') { neg = true; i++; }
        while (i < end && b[i] >= '0' && b[i] <= '9') {
            res = res * 10 + (b[i] - '0');
            i++;
        }
        return neg ? -res : res;
    }
}
