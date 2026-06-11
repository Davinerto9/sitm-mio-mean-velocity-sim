# Diagrama de Despliegue — Simulador de Velocidad Media SITM-MIO (Versión Distribuida)
## Descripción exhaustiva de la arquitectura de alto rendimiento

---

## 1. Visión general del diagrama (Corregida)

El diagrama es un **Diagrama de Despliegue UML** que modela la infraestructura física y lógica del simulador. La arquitectura se fundamenta en el patrón **Separable Dependencies (3.2.8)**, una evolución avanzada del esquema Master-Worker que elimina la contención de datos mediante el particionamiento determinista de estados.

El sistema se despliega sobre una red local conmutada mediante un `<<networkDevice>> Gigabit_Switch`, que interconecta:

1. `<<device>> Master_Node` — Responsable del particionamiento de dependencias y orquestación.
2. `<<device>> Worker_Node` — Nodos de cómputo independientes (Shared-Nothing).
3. `<<storageDevice>> Results_Storage` — Repositorio final de persistencia de resultados.

---

## 2. Nodo: `<<device>> Master_Node`

### Descripción general
Representa el servidor central (Orquestador) encargado de la ingesta masiva de datos y la gestión del ciclo de vida de la simulación. Su función crítica es la **separación de dependencias** para garantizar que los datos de una misma trayectoria lleguen siempre al mismo nodo de cómputo.

### Componentes internos del Master_Node

#### `<<component>> PartitionDispatcher`
- Es el motor de procesamiento de bajo nivel. Implementa el patrón **Producer-Consumer** como el productor principal.
- **Responsabilidad:** Lee el dataset bruto en formato de bytes, identifica los identificadores de bus (`busId`) y aplica la lógica de particionamiento.
- **Operación expuesta:** `createTask(byte[], start, end)` — Procesa una línea del CSV y la convierte en una tarea lógica.
- **Operación expuesta:** `launchMasterLoop(startTime)` — Inicia el ciclo de lectura de disco de alto rendimiento (16MB buffer).
- Contiene una relación interna con el componente `SeparableDependenciesPartitioner` para decidir el destino de cada registro.

#### `<<component>> MasterCoordinator`
- Actúa como el **Servant de ZeroC Ice** y el hub de comunicaciones.
- **Responsabilidad:** Gestiona las colas de mensajes (`workerQueues`) para cada Worker y orquesta el cierre del sistema.
- **Artefacto desplegado:** `<<artifact>> MasterMain.jar (Executable)`
    - Binario Java que contiene el entorno de ejecución de Ice y la lógica de orquestación.
- **Operación expuesta:** `getTask(int workerIndex)` — Punto de entrada para que los Workers soliciten datos (Modelo Pull). Implementa la compresión ZLib antes de la transmisión.
- **Operación expuesta:** `addPartialResult(workerId, results)` — Recibe los cálculos agregados de los Workers y los consolida en el reporte final.
- **Operación expuesta:** `registerWorker(workerId, index)` — Gestiona el saludo inicial (handshake) y la validación de índices de los nodos de cómputo.

#### `<<component>> ReliableSignaling`
- Componente compartido que define las señales de control del protocolo.
- **Operación:** `isEOF` e `isWaitSignal` — Permiten al Master coordinar el flujo asíncrono con los Workers sin pérdida de integridad.

### Artefactos de Almacenamiento
- `<<artifact>> sitm_datagrams.csv`
    - El archivo de datos masivo (Dataset Piloto) de donde el `PartitionDispatcher` extrae la información.

### Protocolos y Conectividad
- **Punto de Escucha:** Puerto TCP 10000.
- **Configuración de Red:** `Ice.ThreadPool.Server.Size=32` para saturar la capacidad de compresión del CPU.
- **Relación de salida:** Envía datos procesados hacia el `Gigabit_Switch` mediante el protocolo Ice/TCP con compresión activada.

---

## 3. Nodo: `<<device>> Worker_Node`

### Descripción general
Representa una **instancia de cómputo independiente** (Shared-Nothing) encargada de la transformación y cálculo cinemático de los datos. En un despliegue de producción, existen *n* instancias de este nodo ejecutándose simultáneamente. Su arquitectura interna está diseñada para garantizar que la "Separación de Dependencias" se mantenga a nivel de memoria RAM, evitando la fragmentación del estado de las trayectorias.

### Componentes internos del Worker_Node

#### `<<component>> WorkerMain`
- Es el punto de entrada y gestor de la infraestructura del nodo.
- **Responsabilidad:** Inicializa la comunicación con el Master, registra el nodo y orquesta el ciclo de vida de los hilos de red y de cómputo.
- **Artefacto desplegado:** `<<artifact>> WorkerMain.jar (Executable)`
    - Binario Java que contiene las librerías de ZeroC Ice y los motores de cálculo optimizados.

#### `<<component>> TaskRequester`
- Actúa como el **Consumidor** en el patrón Producer-Consumer (Figura 3.16).
- **Multiplicidad:** 2 hilos por nodo para maximizar el uso del ancho de banda de red.
- **Operación consumida:** `getTask(index)` — Solicita chunks comprimidos al Master de forma continua hasta recibir la señal `EOF`.
- **Operación interna:** `enqueueTask(chunk)` — Coloca los datos recibidos en una cola local (`chunkQueue`) de tamaño acotado (10 slots) para evitar el desbordamiento de memoria.

#### `<<component>> WorkerTask`
- Es el componente central de procesamiento. Implementa la semántica del patrón **Fork/Join (Figura 3.14)**.
- **Restricción Crítica:** Ejecuta exactamente **1 solo hilo de cómputo** para garantizar que el `SortBuffer` mantenga la integridad de las trayectorias sin fragmentación.
- **Operación expuesta:** `compute(compressedChunk)` — Orquesta la descompresión e inicio del parseo.
- Integra los siguientes subcomponentes de alto rendimiento:
    - **`<<component>> Inflater`**: Realiza la descompresión binaria (ZLib) del chunk recibido para restaurar los bytes originales.
    - **`<<component>> ByteEfficientParser`**: Escanea los bytes directamente (sin crear objetos `String`) para extraer coordenadas, marcas de tiempo e identificadores de bus.
    - **`<<component>> SortBuffer`**: Almacena temporalmente los puntos de cada bus en un bloque de memoria plana, ordenándolos cronológicamente.
    - **`<<component>> SegmentCalculator`**: Aplica las fórmulas de distancia geodésica y velocidad para generar segmentos válidos.

#### `<<component>> ResultAggregator`
- **Responsabilidad:** Consolida los resultados parciales al finalizar el procesamiento o al alcanzar un hito de sincronización.
- **Operación expuesta:** `aggregate(tasks)` — Recorre los mapas de resultados de las tareas y genera un diccionario `PartialResults` listo para ser transmitido.
- **Operación saliente:** `addPartialResult(workerId, results)` — Envía la consolidación final al Master_Node a través del Gigabit_Switch.

### Protocolos y Conectividad
- **Entrada (Red):** Protocolo Ice/TCP a través del puerto configurado por el Master.
- **Mecanismo de Control:** `ReliableSignaling` para detectar el fin de flujo y las pausas del Master.
- **Relación de comunicación:** Conectado bidireccionalmente al `Gigabit_Switch`.

---

## 4. Nodo: `<<storageDevice>> Local_Data_Storage` (Colocalizado)

### Descripción general
Representa la unidad de almacenamiento masivo **físicamente integrada en el Master_Node**. Por decisión de diseño arquitectónico, los datos brutos (`sitm_datagrams.csv`) residen en el mismo nodo que el `PartitionDispatcher` para implementar el patrón de **Data Locality (Localidad de Datos)**.

### Justificación de Diseño
- **Eliminación de Latencia de Red:** Al estar colocalizados, la ingesta de gigabytes de datos se realiza a través del bus de datos interno (SATA/NVMe), evitando saturar el `Gigabit_Switch` con tráfico de entrada bruto. Esto reserva el 100% del ancho de banda de red para el despacho de tareas procesadas hacia los Workers.

### Artefactos De-Facto
- `<<artifact>> sitm_datagrams.csv`
    - Dataset masivo de entrada. Es accedido directamente por el componente `PartitionDispatcher` mediante flujos de bytes de alta velocidad.
- `<<artifact>> sitm_route_month.csv` (Output)
    - Artefacto de salida generado tras la agregación final. Contiene la matriz de resultados `rutas × meses`.

---

## 5. Nodo: `<<storageDevice>> Results_Storage`

### Descripción general
Representa el nodo de persistencia final donde se consolidan los reportes de simulación. Aunque los cálculos se realizan de forma distribuida, la salida se centraliza para su posterior auditoría.

### Componentes internos
- **`<<component>> ExportModule`**: Encargado de transformar el mapa de resultados de la memoria RAM del Master a un formato estructurado en disco.
- **Operación:** `exportResults()` — Escribe los datos finales en el sistema de archivos persistente.

---

## 6. Infraestructura de Red: `<<networkDevice>> Gigabit_Switch`

### Descripción general
Es el elemento de interconexión central que habilita la topología en estrella del clúster.

### Características Técnicas
- **Protocolo Base:** Ethernet 802.3ab (Gigabit).
- **Relaciones de Comunicación:**
    - **Master ↔ Switch:** Transporta chunks comprimidos (Ice/TCP) y recibe resultados parciales.
    - **Worker ↔ Switch:** Canal de alta velocidad para la recepción de tareas y latidos de corazón (heartbeats).

### Patrón de Comunicación: Asynchronous Queuing
El switch actúa como el medio físico para el patrón de **Asynchronous Queuing**. La red permite que el Master "produzca" mensajes en las colas de Ice mientras los Workers los "consumen" de forma independiente, desacoplando los tiempos de procesamiento de cada nodo.

---



