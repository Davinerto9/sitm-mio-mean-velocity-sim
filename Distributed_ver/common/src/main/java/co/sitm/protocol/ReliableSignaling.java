package co.sitm.protocol;

public final class ReliableSignaling {
    
    public static final byte[] MASTER_BUSY_SIGNAL = { 0x01 };
    public static final byte[] EOF_SIGNAL = new byte[0];
    public static final int GUARANTEED_CHUNK_SIZE = 1024 * 1024;

    public static boolean isWaitSignal(byte[] chunk) {
        return chunk != null && chunk.length == 1 && chunk[0] == 0x01;
    }

    public static boolean isEOF(byte[] chunk) {
        return chunk != null && chunk.length == 0;
    }
}
