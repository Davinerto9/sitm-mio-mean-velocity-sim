package co.sitm.protocol;

/**
 * Mecanismo de Reliable Messaging (Figura — Reliable Messaging).
 * Define las señales de control para la coordinación asíncrona entre 
 * Producers y Consumers (Figura 3.16).
 */
public final class ReliableSignaling {
    
    // Señal de espera (Master busy / Queue empty). 
    // Representa el 'Wait/Retry' del diagrama de Reliable Messaging.
    public static final byte[] MASTER_BUSY_SIGNAL = { 0x01 };
    
    // Señal de terminación de flujo (EOF).
    // Garantiza el cierre ordenado del canal.
    public static final byte[] EOF_SIGNAL = new byte[0];
    
    // Tamaño de mensaje garantizado para evitar overhead de procesamiento excesivo
    public static final int GUARANTEED_CHUNK_SIZE = 1024 * 1024;

    public static boolean isWaitSignal(byte[] chunk) {
        return chunk != null && chunk.length == 1 && chunk[0] == 0x01;
    }

    public static boolean isEOF(byte[] chunk) {
        return chunk != null && chunk.length == 0;
    }
}
