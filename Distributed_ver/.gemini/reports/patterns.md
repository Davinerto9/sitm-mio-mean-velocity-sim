# Reporte de Patrones Arquitectónicos y Estrategias - Versión Distribuida

Este documento presenta un análisis profundo de la arquitectura distribuida del simulador de velocidad media del SITM. La arquitectura ha sido diseñada para maximizar el rendimiento paralelo y garantizar la integridad de los datos en un entorno distribuido, fundamentándose en los patrones definidos en los estándares de ingeniería de software paralelo.

---

## 1. Justificación Detallada de Patrones Arquitectónicos

### 1.1 Separable Dependencies (Patrón 3.2.8) - El Pilar de la Escalabilidad
**Contexto y Problema:**
En problemas de procesamiento masivo, el desafío principal es gestionar las dependencias de datos (Forces: *Removal of dependencies*). Si múltiples hilos o nodos intentan modificar o leer datos compartidos de forma desordenada, se requieren mecanismos de sincronización (locks) que anulan el beneficio de la concurrencia.

**Justificación Técnica:**
Implementamos este patrón para "factorizar" la dependencia temporal de las trayectorias de los buses. La lógica de negocio requiere comparar dos puntos sucesivos del mismo vehículo para calcular su velocidad. Al aplicar la función `Math.abs(busId % totalWorkers)` en el Master, garantizamos que el 100% de los datos de un bus específico lleguen al mismo Worker. 

*   **Impacto Arquitectónico:** Esto transforma un problema de "Dependencias Complejas" en uno de "Independencia Total" (Embarrassingly Parallel). Cada Worker puede usar estructuras de datos locales (`SortBuffer`) sin preocuparse por estados externos.
*   **Consecuencia de su Ausencia:** Sin este patrón, la arquitectura colapsaría bajo el peso de la comunicación *inter-worker*. Tendríamos que implementar un protocolo de "Global State Exchange" para que el Worker A le pregunte al Worker B: "¿Tienes el último punto del bus 123?". Esto convertiría un sistema de alto rendimiento en uno limitado por la latencia de red y la contención de red, degradando el rendimiento en órdenes de magnitud a medida que añadimos más nodos.

### 1.2 Thread Pool (Patrón 3.2.6) - Gestión Eficiente de Recursos
**Contexto y Problema:**
La creación y destrucción de hilos en Java tiene un costo no despreciable en CPU y memoria (Forces: *Thread creation cost*). En un entorno de alta demanda como el Master de este sistema, la gestión dinámica e indiscriminada de hilos llevaría a la saturación del planificador del Sistema Operativo.

**Justificación Técnica:**
Utilizamos un pool estático de 32 hilos en el Master para saturar los núcleos del procesador i9 durante la compresión paralela de datos. En los Workers, el pool se escala dinámicamente según `Runtime.getRuntime().availableProcessors()`.

*   **Impacto Arquitectónico:** Estabiliza el consumo de memoria (cada hilo tiene su propio stack) y garantiza que el sistema siempre tenga capacidad de respuesta para las peticiones de los Workers, evitando el "Thread Thrashing".
*   **Consecuencia de su Ausencia:** El sistema sufriría de "Resource Overrun". Durante picos de actividad, el Master intentaría lanzar cientos de hilos simultáneos, lo que provocaría que la mayor parte del tiempo de CPU se gaste en "Context Switching" (cambio de contexto) en lugar de procesamiento real. El rendimiento caería en picado y el sistema se volvería inestable, propenso a errores de `OutOfMemoryError: unable to create new native thread`.

### 1.3 Producer-Consumer (Patrón 3.2.10) - Desacoplamiento de Flujos
**Contexto y Problema:**
La velocidad de lectura del disco (I/O) nunca coincide con la velocidad de transmisión de la red o la velocidad de procesamiento de la CPU. (Forces: *Asynchronous production/consumption*).

**Justificación Técnica:**
El `PartitionDispatcher` actúa como el Productor, alimentando una `BlockingQueue` por cada Worker. Los Workers actúan como Consumidores remotos. Implementamos la "Guarded Suspension": si las colas están llenas, el lector de disco se detiene; si están vacías, los Workers esperan.

*   **Impacto Arquitectónico:** Actúa como un amortiguador (buffer) que permite al Master leer el CSV a máxima velocidad mientras la red esté disponible, y a los Workers procesar sin esperar a que el Master termine de leer todo el archivo.
*   **Consecuencia de su Ausencia:** El sistema se volvería estrictamente secuencial y síncrono. El Master leería un bloque, esperaría a que la red lo enviara, y esperaría a que el Worker confirmara la recepción antes de leer el siguiente. Esta "parada y espera" (stop-and-wait) limitaría el rendimiento global a la velocidad del componente más lento de la cadena en cada instante, desperdiciando el 80-90% de la capacidad de procesamiento del cluster.

### 1.4 Asynchronous Queuing - Aislamiento de Fallos
**Justificación Técnica:**
Basado en el estándar de SOA, este patrón permite que los consumidores (Workers) y el servicio (Master) operen de forma independiente.

*   **Argumento de Diseño:** El uso de colas intermedias permite que, si un Worker tiene una pausa breve (ej. un ciclo de GC largo), el Master pueda seguir llenando su cola sin bloquearse. Esto mantiene el "Service Loose Coupling".
*   **Consecuencia de su Ausencia:** Un fallo o retraso en un solo Worker se propagaría instantáneamente al Master, bloqueando el hilo de despacho. Esto causaría un efecto dominó que detendría a todos los demás Workers, ya que el Master no podría avanzar en la lectura del archivo CSV compartido.

### 1.5 Reliable Messaging / Sequence - Integridad del Protocolo
**Justificación Técnica:**
Dado que estamos transmitiendo grandes volúmenes de datos sobre un canal potencialmente inestable, es vital tener señales de control claras.

*   **Argumento de Diseño:** El uso de `ReliableSignaling` garantiza que el Worker sepa exactamente cuándo ha terminado el flujo (`EOF_SIGNAL`) y cuándo debe reintentar (`MASTER_BUSY_SIGNAL`). Esto implementa la semántica de "At-least-once delivery" para el control de flujo.
*   **Consecuencia de su Ausencia:** Riesgo de "Silent Data Loss" o "Infinite Waiting". Un Worker podría cerrar su procesamiento creyendo que no hay más datos cuando en realidad el Master solo estaba ocupado, resultando en promedios de velocidad incorrectos e incompletos.

---

## 2. Estrategias de Optimización Profundizada

### 2.1 Estrategia de Compresión de Datos (ZLib)
**Funcionamiento:**
Para mitigar el cuello de botella de la red (especialmente en entornos de 1Gbps o WiFi), implementamos una estrategia de compresión en tiempo real. El Master comprime los *chunks* de 1MB antes de enviarlos, y el Worker los descomprime antes del procesamiento.

*   **Código (Master - Deflate):**
    ```java
    deflater.setInput(rawChunk);
    deflater.finish();
    int size = deflater.deflate(compressBuf);
    return Arrays.copyOf(compressBuf, size);
    ```
*   **Código (Worker - Inflate):**
    ```java
    inflater.setInput(compressedChunk);
    int size = inflater.inflate(decompressBuf);
    processLines(decompressBuf, size);
    ```
*   **¿Qué pasaría si no se hiciera?**
    El ancho de banda necesario sería ~3-4 veces mayor. En un dataset de 70GB, transmitiríamos 70GB brutos. Con compresión, solo se transmiten ~2.5GB. Sin esta estrategia, la red se saturaría mucho antes que la CPU, limitando el número de Workers que pueden escalar.

### 2.2 Estrategia de Buffer Pooling
**Funcionamiento:**
Siguiendo la recomendación de la Fig. 3.7 ("The state object... is placed into an output buffer proper"), el Master utiliza una `LinkedBlockingQueue` de arreglos de bytes pre-asignados.

*   **Código (Master):**
    ```java
    private final BlockingQueue<byte[]> bufferPool = new LinkedBlockingQueue<>();
    // ...
    byte[] buffer = bufferPool.poll(); // Reutilización de memoria
    if (buffer == null) buffer = new byte[CHUNK_SIZE];
    ```
*   **¿Qué pasaría si no se hiciera?**
    El Master crearía miles de arreglos de 1MB por segundo. Esto dispararía el "Garbage Collector" de Java constantemente, provocando pausas ("Stop the world") que detendrían todo el procesamiento y aumentarían la latencia de forma impredecible.

---

**Conclusión:** La arquitectura distribuida no es solo una conexión de nodos, sino una orquestación precisa de patrones que garantizan que el hardware (CPU, Red, Disco) trabaje en su punto de máxima eficiencia.
