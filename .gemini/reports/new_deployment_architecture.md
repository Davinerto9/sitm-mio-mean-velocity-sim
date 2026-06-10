# Diagrama de Despliegue – Arquitectura Distribuida de Cómputo Analítico (RF7)
## Descripción de Nivel de Implementación para el Sistema SITM-MIO

---

## 1. Visión general del diagrama

Este documento especifica la arquitectura de despliegue UML para el sistema de procesamiento analítico masivo (RF7), diseñada como un **clúster de cómputo distribuido sin estado compartido**. Reemplaza la arquitectura OLTP original por una topología **MapReduce** implementada manualmente sobre un plano de control RPC (ZeroC Ice), satisfaciendo los rigurosos QAWs de rendimiento, resiliencia y modificabilidad.

La notación es estrictamente UML (`<<device>>`, `<<component>>`, `<<artifact>>`, `<<storageDevice>>`, `<<networkDevice>>`).

Se definen cuatro nodos físicos/lógicos dentro del entorno de alta velocidad del Data Center:
1. `<<storageDevice>> DATA_LAKE_STORAGE`: Sistema de archivos de red para el dataset inmutable.
2. `<<device>> MASTER_ORCHESTRATOR`: El coordinador central del clúster (Servidor Ice).
3. `<<device>> WORKER_COMPUTE_NODE_{1..N}`: Nodos de procesamiento escalables.
4. `<<device>> CCO_ANALYST_TERMINAL`: Punto de entrada para la ejecución de trabajos y la recuperación de resultados.

Se segregan dos redes lógicas para evitar la contención de I/O:
- **Control Plane Network (RPC):** Red de baja latencia para la orquestación vía ZeroC Ice.
- **Data Plane Network (Storage):** Red de alto ancho de banda para el streaming masivo de datos desde el almacenamiento.

---

## 2. Nodo: `<<storageDevice>> DATA_LAKE_STORAGE`

### Descripción general
Representa un **dispositivo de almacenamiento en red (NAS/SAN)** o un **sistema de archivos distribuido (HDFS)**. Es la única fuente de verdad para los datos históricos. Su diseño se centra en maximizar el *throughput* de lectura secuencial concurrente.

### Componentes internos y Artefactos

#### `<<component>> Network_File_System_Daemon`
- Daemon del sistema operativo (ej. `nfsd`) que sirve los archivos a través de la Data Plane Network.
- **Artefactos gestionados:**
    - `<<artifact>> datagrams-pilot-dataset.csv`: El dataset histórico de ~10^9 registros.
    - `<<artifact>> active-routes-catalog.csv`: Catálogo maestro de rutas.
- **Operación expuesta (a nivel de Sistema Operativo):** `read(fileHandle, buffer, offset, count)` — invocada por los Workers.

### Protocolo de comunicación saliente
- **Protocolo:** NFSv4/TCP, SMB3/TCP.
- **Operación:** Transferencia de bloques de datos.

---

## 3. Nodo: `<<device>> MASTER_ORCHESTRATOR`

### Descripción general
El nodo central no-paralelizable que actúa como el **cerebro del clúster**. Es un servidor liviano cuya única responsabilidad es la coordinación, el monitoreo y la consolidación de resultados. **Jamás toca los datos crudos del CSV.**

### Componentes internos del MASTER_ORCHESTRATOR

#### `<<component>> Ice_Master_Endpoint`
- Implementa la interfaz `MasterCoordinator` de `MIO.ice`. Escucha en un puerto TCP conocido.
- **Operaciones expuestas (RPC):**
    - `registerWorker(string workerId, WorkerTaskPrx proxy)`: Un Worker se une al clúster, proveyendo un proxy para ser llamado de vuelta (callback).
    - `heartbeat(string workerId)`: Recibe un "ping" de supervivencia.
    - `submitPartialResults(string workerId, Map<string, RouteMonthStats> partials)`: Un Worker entrega su mapa de resultados agregados.
    - `notifyTaskCompletion(string workerId)` / `notifyTaskFailure(string workerId, string error)`.

#### `<<component>> Logical_File_Partitioner`
- **Orquestación:** Al iniciar un trabajo, determina el tamaño en bytes del archivo `datagrams-pilot-dataset.csv`.
- **Algoritmo de Particionamiento:** Divide el tamaño total entre el número de Workers registrados. Para cada partición, ajusta el `offsetEnd` leyendo hacia adelante hasta encontrar el próximo carácter `
`, garantizando que ningún registro quede truncado entre dos Workers.
- **Operación consumida:** Invoca `startTask(TaskAssignment assignment)` sobre el proxy del Worker.

#### `<<component>> Resilience_Manager (QAW-02)`
- Mantiene una `ConcurrentHashMap<string, WorkerStatus>` donde `WorkerStatus` es un objeto que contiene `{ lastHeartbeat: long, state: [IDLE|BUSY|SUSPECTED] }`.
- Un hilo en segundo plano escanea este mapa. Si `now() - lastHeartbeat > TIMEOUT`, cambia el estado a `SUSPECTED`. Si persiste, lo marca como `DEAD`, recupera su `TaskAssignment` y lo re-encola.

#### `<<component>> Global_Results_Reducer`
- Recibe los mapas parciales de cada Worker.
- Agrega los resultados finales en una `HashMap<string, RouteMonthStats>` global.
- **Cálculo Final:** Itera el mapa final y calcula la velocidad promedio (`sumDistance / sumTime * 3.6`).
- **Artefacto generado:** `<<artifact>> final_velocity_report.csv`.

---

## 4. Nodo: `<<device>> WORKER_COMPUTE_NODE_{1..N}`

### Descripción general
Nodos de cómputo idénticos y sin estado. Su escalabilidad horizontal es la clave para cumplir los QAWs de rendimiento. Cada Worker es una JVM autocontenida que ejecuta el pipeline de procesamiento.

### Componentes internos del WORKER_COMPUTE_NODE

#### `<<component>> Ice_Worker_Endpoint`
- Implementa la interfaz `WorkerTask` y es un cliente de `MasterCoordinator`.
- **Operación expuesta (RPC):** `startTask(TaskAssignment assignment)` — El punto de entrada que dispara el pipeline de procesamiento local.
- **Operaciones consumidas (RPC):** Llama a `registerWorker` al inicio. Un hilo demonio llama a `heartbeat` cada 2 segundos. Llama a `submitPartialResults` al finalizar su tarea.

#### `<<component>> IO_Producer_Thread`
- Hilo único que gestiona todo el I/O de disco para evitar contención.
- Usa `java.nio.channels.FileChannel` y `MappedByteBuffer` para leer la partición de bytes asignada desde el `DATA_LAKE_STORAGE`.
- Carga los datos en *chunks* de 8MB.
- **Operación expuesta:** `ringBuffer.publish(byteChunk)` — Coloca el bloque de bytes en la cola para los consumidores.

#### `<<component>> Disruptor_Ring_Buffer (QAW-01)`
- Implementación de `LMAX Disruptor` para comunicación inter-hilo de ultra-baja latencia.
- **Pre-aloca eventos** (`DatagramEvent`) para eliminar por completo el *Garbage Collection* en el camino caliente del procesamiento.
- Implementa **Backpressure** de forma natural: si los hilos consumidores no han terminado de procesar los eventos, el `IO_Producer_Thread` no podrá publicar nuevos *chunks*, bloqueándose y esperando.

#### `<<component>> MapSortReduce_Engine (QAW-03, QAW-04)`
- Es un pool de hilos (`n_cores - 1`) que actúan como consumidores del Disruptor.
- **Fase MAP (Strategy Pattern):**
    - Parsea el `byteChunk` usando el código *Zero-Copy* ya validado.
    - Aplica una estrategia de afinidad: si `hash(busId) % totalWorkers != myWorkerId`, el datagrama es descartado. Esto asegura que todos los datos de un bus residan en un único Worker.
    - Los datos se acumulan en: `ThreadLocal<Map<Integer, List<DatagramRecord>>>`.
- **Fase SORT (Garantía de Integridad):**
    - Una vez que el `IO_Producer_Thread` termina, se dispara una barrera. Cada hilo de trabajo ordena sus mapas locales: `list.sort(Comparator.comparingLong(DatagramRecord::getTimestamp))`.
- **Fase REDUCE (Inyección de Dependencia - QAW-04):**
    - Se invoca una interfaz `ReducerStrategy` (inyectada al inicio del trabajo). Para RF7, la implementación es `VelocityReducer`.
    - `VelocityReducer` itera las listas ordenadas, calcula `Δd/Δt`, aplica filtros de negocio (velocidad > 120km/h), y acumula los resultados en un mapa final (`Map<string, RouteMonthStats>`).
- ** consolidación local:** Los resultados de todos los hilos del pool se consolidan antes de enviarlos al Master.

---

## 5. Nodo: `<<device>> CCO_ANALYST_TERMINAL`
(...sin cambios significativos respecto a la descripción anterior, es el lanzador del trabajo...)

---
## 6. Infraestructura de Red (Detallada)
(...sin cambios significativos respecto a la descripción anterior, la segregación es clave...)

---
## 7. Flujo completo de datos (Con enfásis en QAWs)
(...el flujo es el mismo, pero ahora cada paso tiene una justificación de QAW implícita...)

---

## 8. Relaciones `<<use>>`
(...sin cambios significativos...)

---

## 9. Resumen de componentes por nodo (Detallado)

| Nodo | Tipo UML | Componentes internos | Artefactos | Justificación QAWs Satisfechos |
|---|---|---|---|---|
| DATA_LAKE_STORAGE | `<<storageDevice>>` | Network_File_System_Daemon | `...dataset.csv`, `...catalog.csv` | **QAW-01**: Permite lectura paralela masiva. |
| MASTER_ORCHESTRATOR | `<<device>>` | Ice_Master_Endpoint, Logical_File_Partitioner, Resilience_Manager, Global_Results_Reducer | `...report.csv` | **QAW-02**: Resilience_Manager. **QAW-04**: Lógica de negocio desacoplada. |
| WORKER_COMPUTE_NODE | `<<device>>` | Ice_Worker_Endpoint, IO_Producer_Thread, Disruptor_Ring_Buffer, MapSortReduce_Engine | — | **QAW-01**: I/O-CPU desacoplado. **QAW-03**: Fase SORT. **QAW-04**: Reducer inyectado. |
| CCO_ANALYST_TERMINAL | `<<device>>` | UI_Batch_Launcher | — | N/A (fuera del core de cómputo) |

---

## 10. Resumen de operaciones (Slice para `MIO.ice`)

```slice
// MIO.ice - Contrato de Control para el Clúster de Cómputo Analítico
module MIO {

    // Representa un bloque de trabajo asignado a un Worker.
    // El Master lo envía, el Worker lo ejecuta.
    struct TaskAssignment {
        string jobId;
        string sourceFilePath; // Ruta de red al CSV en el Data Lake
        long startOffsetBytes;
        long endOffsetBytes;
    };
    
    // Agregado numérico para un Route-Month. Se transmite del Worker al Master.
    struct RouteMonthStats {
        double sumDistanceMeters;
        double sumTimeSeconds;
        long segmentCount;
    };

    // Un diccionario de resultados parciales.
    // La clave es una concatenación: "lineId_YYYY-MM"
    dictionary<string, RouteMonthStats> PartialResults;

    // Interfaz que cada Worker debe implementar para ser controlado por el Master.
    interface WorkerTask {
        // idempotent
        void startTask(TaskAssignment assignment);
        // Opcional: para control administrativo
        void ping(); 
    };

    // Interfaz principal del Master, consumida por los Workers.
    interface MasterCoordinator {
        void registerWorker(string workerId, WorkerTaskPrx proxy);
        // idempotent
        void heartbeat(string workerId);
        void submitPartialResults(string workerId, string jobId, PartialResults partials);
        void notifyTaskCompletion(string workerId, string jobId);
        void notifyTaskFailure(string workerId, string jobId, string errorMessage);
    };
};
```
---
*Este documento es la especificación de diseño final para la arquitectura distribuida. Cada componente y operación está directamente trazado a un atributo de calidad no funcional, garantizando que la implementación resultante sea performante, resiliente, correcta y mantenible.*