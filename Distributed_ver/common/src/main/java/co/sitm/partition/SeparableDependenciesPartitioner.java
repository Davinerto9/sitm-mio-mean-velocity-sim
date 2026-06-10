package co.sitm.partition;

/**
 * Implementación del patrón Separable Dependencies (3.2.8 / Figura 3.13).
 * Este componente es responsable de la lógica de "separateDependencies()".
 */
public final class SeparableDependenciesPartitioner {

    /**
     * Lógica de separateDependencies():
     * Analiza el busId y determina a qué partición (worker) pertenece.
     * Al factorizar esta dependencia, permitimos que los Workers operen
     * sin necesidad de comunicación global.
     */
    public static int separateDependencies(int busId, int totalWorkers) {
        if (totalWorkers <= 0) return 0;
        return Math.abs(busId % totalWorkers);
    }
}
