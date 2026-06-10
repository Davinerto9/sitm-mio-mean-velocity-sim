# Justificación Arquitectónica de Nivel de Implementación
## Mapeo de Decisiones de Diseño a Atributos de Calidad (QAWs)

Este documento es el apéndice de `new_deployment_architecture.md`. Cada decisión de rediseño se justifica explícitamente contra los QAWs de negocio y técnicos acordados.

---

### CAMBIO 1: Erradicación del Nodo `MIO_Operational_DB`
**Descripción:** La base de datos relacional ha sido reemplazada por un `DATA_LAKE_STORAGE` basado en sistema de archivos.
**Justificación Arquitectónica Profunda (QAW-01):**
El **QAW-01** exige que el cálculo mensual se complete en `< 1 hora` y las consultas ad-hoc en `< 20 minutos`. Una arquitectura basada en RDBMS falla catastróficamente este requisito por **I/O-Boundness**.
*   **Cálculo de Falla:** Un dataset de 100GB, para ser leído por un `Calculador`, debe viajar por la red desde el servidor de base de datos. En una red de 1 Gbps (~110 MB/s teóricos), el tiempo *mínimo* de transferencia de datos, sin contar el procesamiento, es `100,000 MB / 110 MB/s ≈ 909 segundos ≈ 15 minutos`. Esto consume casi la totalidad de la ventana de la consulta ad-hoc solo para *mover* los datos.
*   **Solución:** Al usar `DATA_LAKE_STORAGE`, los Workers leen los datos en paralelo desde una fuente de I/O de disco optimizada para *throughput* secuencial, no para consistencia transaccional, cumpliendo así con los estrictos límites de tiempo.

---

### CAMBIO 2: Descomposición del `DATACENTER` en `MASTER_ORCHESTRATOR` y `WORKER_COMPUTE_NODE`
**Descripción:** El nodo monolítico `DATACENTER` fue descompuesto en un patrón de clúster explícito.
**Justificación Arquitectónica Profunda (QAW-02, QAW-04):**
1.  **QAW-02 (Resiliencia):** Un `DATACENTER` monolítico es un **Punto Único de Fallo (SPOF)**. Si el proceso `Calculador` falla, todo el trabajo se pierde. El modelo Master-Worker permite que el `MASTER_ORCHESTRATOR`, a través de su `Resilience_Manager`, detecte la caída de un `WORKER_COMPUTE_NODE` y reasigne su trabajo, cumpliendo el requisito de **recuperación sin intervención humana**.
2.  **QAW-04 (Modificabilidad):** Un monolito tiende a acoplar fuertemente la lógica. Descomponer el sistema fuerza una separación de responsabilidades: el `MASTER` se ocupa de la orquestación, los `WORKER` del cómputo. Esto permite que en el futuro un desarrollador cree un nuevo `ReducerStrategy` (ej. para `QAW-04`) sin tocar la lógica de orquestación del Master, satisfaciendo el requisito de **extensibilidad en < 3 días-persona**.

---

### CAMBIO 3: Segregación de Red (`Control Plane` vs. `Data Plane`) y Principio de `Data Locality`
**Descripción:** Se ha definido explícitamente que ZeroC Ice (RPC) solo se usa para control, mientras que el acceso a datos se hace vía una LAN de almacenamiento.
**Justificación Arquitectónica Profunda (QAW-01):**
El **QAW-01** es inalcanzable si los datos viajan por la misma red que los comandos de control.
*   **Anti-Patrón:** Enviar `byte[]` masivos vía RPC (ZeroC Ice) no solo satura la red, sino que además incurre en un alto costo de CPU por la serialización/deserialización en ambos extremos (Master y Worker).
*   **Solución:** Al adoptar **Data Locality**, el Master envía un objeto `TaskAssignment` de unos pocos bytes. El Worker recibe este comando y abre un stream de alto *throughput* directamente contra el `DATA_LAKE_STORAGE`. Esto mantiene la `Control Plane Network` despejada para los `heartbeats` de baja latencia (crítico para `QAW-02`) y maximiza el ancho de banda del hardware para lo que realmente importa: leer el dataset.

---

### CAMBIO 4: Introducción del Pipeline `Productor -> Disruptor -> Consumidor` en el Worker
**Descripción:** El componente monolítico `Calculador de velocidad` fue reemplazado por un pipeline reactivo interno.
**Justificación Arquitectónica Profunda (QAW-01):**
Para cumplir la ventana de `< 1 hora`, la CPU y el Disco del Worker deben operar al 100% de su capacidad sin interferirse.
*   **Anti-Patrón:** Un único hilo que lee del disco y luego procesa, estaría perpetuamente en uno de dos estados: `IO_WAIT` (esperando al disco) o `RUNNABLE` (usando la CPU). Nunca ambos a la vez.
*   **Solución:** El `Productor_IO_Thread` se dedica a estar en `IO_WAIT`, llenando el `Disruptor_Ring_Buffer`. Los hilos del `MapSortReduce_Engine` se dedican a estar en `RUNNABLE`, vaciando el buffer. Esta especialización de hilos y la comunicación de ultra-baja latencia del Disruptor permiten que el hardware físico (HDD/SSD y CPU) opere en paralelo, maximizando el *throughput* y cumpliendo el **QAW-01**. La contrapresión (*backpressure*) inherente del Disruptor evita el `OutOfMemoryError`.

---

### CAMBIO 5: Formalización de la Fase `SORT` en el `MapSortReduce_Engine`
**Descripción:** Se ha hecho mandatoria una fase de ordenamiento explícita en memoria antes del cálculo.
**Justificación Arquitectónica Profunda (QAW-03):**
El **QAW-03** exige un **0.00% de error matemático por desorden cronológico**. La implementación `Concurrent_ver` original falla esta prueba.
*   **Prueba de Falla:** Como se detalla en la crítica, un algoritmo de ventana deslizante simple sobre datos no ordenados (`dt = T_actual - T_previo`) descarta silenciosamente los registros que llegan tarde, corrompiendo el resultado final.
*   **Solución:** El único método para garantizar la integridad es materializar la lista de eventos por vehículo en memoria y ejecutar una operación de ordenamiento (`list.sort()`) antes de iterarla. La fase `SORT` en el `MapSortReduce_Engine` es la implementación directa y única de esta garantía matemática. Aunque consume más RAM temporalmente, es un trade-off no negociable para asegurar la **corrección del resultado analítico**.

---

### CAMBIO 6: Introducción del `Strategy Pattern` para el `Reducer`
**Descripción:** El motor de cálculo ya no está cableado a la lógica de velocidad, sino que consume una interfaz `ReducerStrategy`.
**Justificación Arquitectónica Profunda (QAW-04):**
El **QAW-04** demanda que la arquitectura sea una plataforma extensible, no una solución de un solo uso.
*   **Anti-Patrón (Monolito Lógico):** Si la lógica `v = d/t` estuviera embebida directamente en el `MapSortReduce_Engine`, para añadir un nuevo cálculo (ej. "tiempo en parada"), un desarrollador tendría que modificar esta clase compleja y de alto riesgo, con altas probabilidades de introducir regresiones.
*   **Solución (Inversión de Dependencia):** Al inyectar una estrategia (`VelocityReducer`), el motor de cómputo solo se preocupa de *orquestar* el Map-Sort-Reduce. La lógica de negocio reside en clases pequeñas, aisladas y fáciles de probar unitariamente. Un nuevo desarrollador puede crear una `StopDurationReducer` que implemente la misma interfaz y "enchufarla" al motor, cumpliendo el requisito de **extensibilidad en < 3 días-persona** del **QAW-04**.