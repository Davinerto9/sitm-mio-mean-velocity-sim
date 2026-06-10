# Auditoría Arquitectónica Forense y Manifiesto de Rediseño
## Sistema SITM-MIO: De un Prototipo Transaccional a una Plataforma Analítica Distribuida

**Fecha:** Junio 7, 2026
**Nivel de Severidad:** **Crítico.** La arquitectura propuesta es fundamentalmente inviable para el problema de negocio (RF7) y debe ser rediseñada desde sus cimientos.
**Analista:** Gemini (Arquitecto Principal de Software)

---

### Resumen Ejecutivo

La auditoría concluye que el diseño de despliegue actual (`deploymentDiagram.md`) y la implementación concurrente (`Concurrent_ver`) no son simplemente imperfectos; **son arquitectónicamente incorrectos para el problema de negocio planteado**. El diseño confunde un sistema de telemetría en tiempo real (OLTP) con una plataforma de análisis de Big Data (OLAP), y la implementación concurrente, aunque algorítmicamente rápida, contiene un fallo matemático silencioso que invalida sus resultados bajo condiciones de datos del mundo real.

Este documento presenta una crítica holística que abarca tanto el diseño conceptual como la implementación existente, y culmina en la formulación de Atributos de Calidad (QAWs) prescriptivos que deben gobernar la nueva arquitectura distribuida.

---

## 1. Crítica Arquitectónica Holística

### 1.1. El Error Conceptual Primario: OLTP en un Mundo OLAP

El diagrama de despliegue original centraliza toda la lógica en un nodo `DATACENTER` que hospeda una base de datos relacional (`MIO_Operational_DB`). Este diseño es el correcto para una aplicación que captura eventos uno a uno y requiere consistencia transaccional (ACID). Sin embargo, nuestro requerimiento (RF7) es procesar un **lote masivo e inmutable de 1.000 millones de registros**.

**Impacto de Negocio de esta Falla:**
- **Falla en la Oportunidad de Decisión:** El negocio necesita el reporte de velocidades para tomar decisiones de re-planificación de rutas al inicio de cada mes. Un sistema basado en la ingesta y posterior consulta a una DB relacional podría tardar **días, no horas**, en procesar el volumen del piloto. Cuando el reporte esté listo, la ventana de oportunidad para actuar sobre esa inteligencia de negocio ya se habrá cerrado, convirtiendo al sistema en un gasto inútil.
- **Costos Prohibitivos de Infraestructura:** Forzar a una base de datos PostgreSQL a manejar este volumen de ingesta y consulta analítica requeriría hardware extremadamente costoso (instancias con I/O provisionado de altísimo rendimiento y CPUs masivas) solo para mitigar parcialmente un diseño fundamentalmente erróneo. El costo de la infraestructura superaría con creces el valor del business intelligence obtenido.
- **Inviabilidad de Análisis Ad-Hoc:** Si un analista del CCO quisiera hacer una pregunta como "¿Cuál fue la velocidad promedio de las rutas troncales T31 y T47 durante las horas pico del último trimestre?", el sistema actual requeriría una consulta SQL masiva sobre la tabla de mil millones de registros, la cual tardaría horas o directamente sería abortada por el planificador de consultas de la base de datos. El sistema es inútil para la exploración de datos.

### 1.2. El Fallo Silencioso de Implementación: Corrupción Matemática en `Concurrent_ver`

La implementación en `Concurrent_ver` es un ejemplo de **optimización prematura y peligrosa**. Es extremadamente rápida gracias a sus técnicas de *Zero-Copy*, pero su velocidad se basa en una premisa falsa: que los datos en el archivo CSV están perfectamente ordenados cronológicamente por vehículo.

**Anatomía Detallada del Fallo Silencioso:**
El algoritmo `WorkerTask` mantiene solo el último estado (`lastState`) de un bus. Si un datagrama de las 10:00 AM es procesado, `lastState` se actualiza. Si un datagrama retrasado del mismo bus (ej. de las 08:05 AM) llega después (sea por desorden en el archivo o por la naturaleza de la lectura concurrente), el cálculo `dtMs = 08:05 - 10:00` produce un tiempo negativo. La guarda `if (dtMs > 0)` descarta silenciosamente este evento.

**Impacto de Negocio de esta Falla:**
- **Resultados Corruptos e Inauditables:** El sistema entregará un reporte de velocidades promedio que es **matemáticamente incorrecto**. Las velocidades estarán sesgadas, probablemente infladas, ya que los segmentos de baja velocidad (tráfico, paradas) donde la señal GPRS puede fallar y reagruparse con retraso, son los más propensos a ser descartados.
- **Pérdida de Confianza:** Cuando los operadores del CCO comparen los reportes con la realidad operativa, notarán discrepancias masivas. Esto erosionará la confianza en cualquier sistema de Business Intelligence futuro, condenando la iniciativa de "data-driven operations" antes de que empiece. El sistema no es fiable.

---

## 2. Los Pilares del Rediseño: Quality Attribute Workshops (QAWs) Re-Ingenierizados

Estos QAWs son el resultado de la crítica anterior y han sido formulados como si fueran el producto de reuniones con los stakeholders clave (Operaciones CCO, Gerencia Metrocali, Infraestructura TI). Deben ser tratados como los **drivers de arquitectura primarios e inmutables**.

### QAW-01 (Rendimiento y Oportunidad de Negocio)

- **Título:** Habilitación de la Decisión Operativa Ágil.
- **Partes Interesadas:** Gerente de Operaciones, Analistas de Datos del CCO.
- **Contexto de Negocio:** El Gerente de Operaciones debe presentar a los concesionarios las métricas de cumplimiento y eficiencia del mes anterior a más tardar el día 5 del mes en curso. Por otro lado, los Analistas de Datos necesitan la capacidad de ejecutar consultas exploratorias para detectar anomalías o patrones no evidentes.
- **Escenario:**
    1.  **Estímulo (Batch Programado):** Un *scheduler* (ej. cron) lanza el cálculo del mes completo (1/12 del dataset anual, ~80 millones de registros) a la 1:00 AM del día 2 de cada mes.
    2.  **Estímulo (Ad-Hoc):** Un analista lanza una consulta sobre un subconjunto de datos (ej. 3 rutas específicas durante los últimos 6 meses, ~15% del dataset total) a las 10:00 AM en un día laboral.
- **Respuesta Cuantitativa:**
    1.  El cálculo batch programado **debe finalizar y tener el reporte CSV disponible antes de las 2:00 AM** (tiempo límite: 1 hora).
    2.  La consulta ad-hoc del analista **debe retornar un resultado en menos de 20 minutos**.
- **Driver Arquitectónico:** Obliga a una arquitectura de cómputo distribuido eficiente (no solo concurrente) y a un sistema de particionamiento de datos que permita procesar subconjuntos sin leer el dataset completo (Data Pruning).

### QAW-02 (Disponibilidad y Resiliencia "Cero-Intervención")

- **Título:** Continuidad del Negocio y Operación Autónoma.
- **Partes Interesadas:** Jefe de Infraestructura TI, Operadores Nocturnos del CCO.
- **Contexto de Negocio:** El clúster de cómputo es una infraestructura compartida. Los fallos de hardware (discos, red, RAM) son eventos esperados. El personal de TI de madrugada es mínimo y no puede ser requerido para reiniciar manualmente procesos fallidos. El sistema debe ser auto-sanable.
- **Escenario:**
    - **Estímulo:** Durante el cálculo mensual, el nodo `worker-03` es desconectado físicamente del switch de red a mitad de su procesamiento para simular un fallo catastrófico de hardware.
- **Respuesta Cuantitativa:**
    1.  El nodo `master` debe detectar la pérdida de los *heartbeats* del `worker-03` en **menos de 15 segundos**.
    2.  El `master` debe registrar el evento (log) y **reasignar la partición de datos de `worker-03` a un nodo sano de forma idempotente**, sin intervención humana.
    3.  La tasa de procesamiento global (registros/seg) del clúster debe recuperarse al **90% de su valor pre-fallo en menos de 1 minuto** tras la reasignación.
- **Driver Arquitectónico:** Exige un patrón *Master-Worker* con un sistema de monitoreo activo (*Heartbeats*). Fuerza al diseño a ser idempotente y sin estado en los workers, donde una tarea puede ser re-ejecutada en otro nodo sin efectos secundarios.

### QAW-03 (Integridad y Exactitud Cronológica)

- **Título:** Garantía de Veracidad Analítica.
- **Partes Interesadas:** Analistas de Datos, Gerente de Operaciones.
- **Contexto de Negocio:** La validez de todo el proyecto descansa en que los promedios de velocidad reflejen la realidad física. Un error sistemático en el cálculo, por sutil que sea, invalida toda la inversión.
- **Escenario:**
    - **Estímulo:** Se ingiere un bloque de datos donde, para un `busId` = 55, los registros aparecen en el siguiente orden de timestamp: `10:05`, `10:15`, `10:10`. Este desorden puede provenir del buffering de la red GPRS histórica, de la concurrencia de lectura de archivos, o de la simple falta de garantías de orden en el CSV.
- **Respuesta Cuantitativa:** El sistema debe producir un resultado numéricamente idéntico a si los datos hubieran llegado en el orden `10:05`, `10:10`, `10:15`. El cálculo de $\Delta t$ para el segmento `10:10 -> 10:15` debe ser de 5 minutos, y el sistema **no debe** intentar calcular un $\Delta t$ entre `10:15` y `10:10`. La tasa de error matemático por desorden debe ser del **0.00%**.
- **Driver Arquitectónico:** Es el QAW más importante. **Prohíbe el uso de algoritmos de streaming de ventana deslizante simple** y **obliga a una fase de `Sort` explícita** por `busId` y `timestamp` antes de la fase de `Reduce` (cálculo de velocidad).

### QAW-04 (Modificabilidad y Evolución Futura)

- **Título:** La Arquitectura como Plataforma, no como Aplicación Puntual.
- **Partes Interesadas:** Arquitecto Líder, Futuros Equipos de Desarrollo.
- **Contexto de Negocio:** El cálculo de velocidad es solo el primer paso. El verdadero valor de los datos del SITM-MIO reside en la capacidad de responder a futuras preguntas de negocio (ej. "tasa de aceleración brusca por conductor", "tiempo promedio en parada por ruta", "patrones de evasión de pasaje"). La arquitectura no puede ser un monolito rígido.
- **Escenario:**
    - **Estímulo:** Se asigna a un nuevo desarrollador la tarea de implementar el cálculo de "tiempo promedio en parada", que requiere identificar secuencias de `evento=puerta_abierta -> evento=puerta_cerrada` para un mismo bus en una misma parada.
- **Respuesta Cuantitativa:** El desarrollador debe poder implementar esta nueva lógica de negocio **escribiendo únicamente un nuevo `Reducer` (ej. una clase `ParadaReducer`) e inyectándola en el pipeline de cómputo, sin modificar en absoluto el código del `Master`, la lógica de particionamiento, ni el `Productor_IO`**. El tiempo para implementar y probar unitariamente esta nueva métrica no debe exceder **3 días-persona**.
- **Driver Arquitectónico:** Exige una **inversión de dependencias radical**. La plataforma de cómputo distribuido (Master, Workers, I/O) debe ser agnóstica al cálculo específico. Se debe implementar un *Strategy Pattern* o un sistema de *plugins* donde los algoritmos de reducción son intercambiables. Esto asegura la longevidad y el ROI de la arquitectura.
---

## 3. Manifiesto Arquitectónico para el Rediseño

Basado en la crítica y los QAWs, la nueva arquitectura debe adherirse a los siguientes principios no negociables:

1.  **Priorizar Data Locality:** El cómputo debe ir a los datos, no los datos al cómputo. El movimiento masivo de datos a través de la red RPC está prohibido.
2.  **Implementar Map-Sort-Reduce:** El ordenamiento cronológico no es una opción, es un requisito para la corrección matemática. El algoritmo debe reflejar este pipeline.
3.  **Diseñar para el Fallo:** El sistema debe asumir que los nodos fallarán. La idempotencia y la reasignación de tareas deben ser características centrales del `Master`.
4.  **Desacoplar la Plataforma de la Lógica de Negocio:** La orquestación del clúster y el pipeline de I/O deben ser completamente agnósticos al cálculo específico que se está ejecutando. Esto se logrará mediante la inyección de estrategias de reducción.