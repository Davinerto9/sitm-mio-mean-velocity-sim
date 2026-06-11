# Diagrama de Despliegue – Sistema de Información SITM-MIO
## Descripción exhaustiva para contexto arquitectónico

---

## 1. Visión general del diagrama

El diagrama es un **Diagrama de Despliegue UML** que modela la arquitectura física y lógica del sistema de información del SITM-MIO. Representa **tres nodos físicos principales** (dispositivos/entornos de ejecución), sus **componentes internos**, los **artefactos desplegados**, y todas las **relaciones de comunicación e interacción** entre ellos. La notación utilizada sigue el estándar UML con estereotipos (`<<device>>`, `<<component>>`, `<<artifact>>`, `<<storageDevice>>`, `<<networkDevice>>`, `<<Executable>>`).

Los tres nodos físicos son:
1. `<<device>> BUS` — el vehículo físico en operación
2. `<<device>> SPD` — dispositivo de paradas (Stop Point Device)
3. `<<device>> CCO` — Centro de Control de Operación de Metrocali
4. `<<storageDevice>> DATACENTER` — centro de datos que aloja la base de datos operacional

Todos estos nodos se comunican a través de una **WAN Network** (red de área amplia), con protocolos diferenciados por tramo.

---

## 2. Nodo: `<<device>> BUS`

### Descripción general
Representa el **computador embebido instalado a bordo de cada bus del SITM-MIO**. Es el punto de origen de todos los datos operativos del sistema. Cada bus del sistema tiene este dispositivo, por lo que en producción existen hasta ~1.300 instancias simultáneas de este nodo.

### Componentes internos del BUS

#### `<<component>> Driver de sensores`
- Es el componente encargado de **leer y gestionar los ~40 sensores físicos** instalados en el bus (sensores de posición GPS, sensores de puertas, acelerómetros, etc.).
- Contiene un artefacto desplegado:
    - `<<artifact>> <<Executable>> driver-sensores.bin`
        - Es el **binario ejecutable** que corre directamente sobre el hardware embebido del bus.
        - Representa el programa de bajo nivel que interactúa con el hardware de sensores.
        - Estereotipado como `<<Executable>>` para indicar que es un artefacto ejecutable binario (no un script ni librería).
- **Operación expuesta:** `recibirLectura` — mediante esta operación el Driver de sensores recibe las lecturas de los sensores físicos del bus y las pone a disposición del Controlador_Bus.

#### `<<component>> UI`
- Es la **interfaz de usuario instalada en el bus**, accesible para el conductor del vehículo.
- Permite al conductor **reportar eventos directamente** desde el vehículo (incidentes de seguridad, fallas mecánicas, situaciones de emergencia).
- **Operación expuesta:** `eventoReportado` — mediante esta operación la UI notifica al Controlador_Bus que el conductor ha generado un evento manual (p. ej. botón de pánico, reporte de accidente).

#### `<<component>> Controlador_Bus`
- Es el **componente central y orquestador del nodo BUS**.
- Recibe lecturas del Driver de sensores (vía `recibirLectura`) y eventos del conductor (vía `eventoReportado`).
- **Agrupa la información** recolectada en un registro denominado **datagrama**, que contiene: posición GPS, estado de sensores, código de evento, timestamp, identificador de bus, identificador de ruta, entre otros campos operativos.
- **Transmite los datagramas** hacia la WAN Network mediante la operación `sendDatagram`, utilizando el protocolo **GPRS**.
- Es el responsable de la **cadencia de transmisión** (cada 20–30 segundos en operación normal).
- En caso de pérdida de conectividad GPRS, es el responsable de **almacenar los datagramas localmente** hasta que la conexión se restaure, para luego reenviarlos con su timestamp original.

### Protocolo de comunicación saliente del BUS
- **Protocolo:** GPRS (General Packet Radio Service)
- **Operación:** `sendDatagram` → enviado hacia la WAN Network con destino al DATACENTER
- **Frecuencia:** cada 20–30 segundos por bus, generando hasta ~65 datagramas/segundo en toda la flota simultáneamente

---

## 3. Nodo: `<<device>> SPD` (Stop Point Device)

### Descripción general
Representa el **dispositivo instalado en cada parada o estación** del SITM-MIO en la ciudad de Cali. Su rol en el diagrama es proveer información estática o semi-estática sobre las **estaciones y paradas de las rutas**, así como potencialmente capturar eventos en los puntos de parada.

### Componentes internos del SPD

#### `<<component>> Controlador_SPD`
- Es el componente principal del nodo SPD.
- Gestiona la información de la parada o estación física donde está instalado.
- **Operación expuesta:** `transmitirPosicionesGPS` — transmite información de posición de las estaciones/paradas hacia la WAN Network con destino al DATACENTER.
- Se comunica con el DATACENTER mediante el protocolo **TCP** a través de la WAN Network.

### Protocolo de comunicación saliente del SPD
- **Protocolo:** TCP
- **Operación:** `transmitirPosicionesGPS` → enviado hacia la WAN Network con destino al DATACENTER

---

## 4. Nodo: `<<storageDevice>> DATACENTER`

### Descripción general
Representa el **centro de datos** del sistema. Es el nodo receptor de todos los datagramas provenientes de los buses y de la información de las estaciones. Aloja la base de datos operacional del sistema y los componentes de procesamiento y validación de datagramas. Es el núcleo de persistencia y cómputo del sistema.

### Componentes internos del DATACENTER

#### `<<component>> Procesador de datagramas`
- Recibe los datagramas desde la WAN Network (provenientes de los buses vía GPRS y del SPD vía TCP).
- **Operación expuesta:** `getDatagram` — es el punto de entrada de los datagramas al DATACENTER; consume los datagramas llegados desde la red.
- Una vez recibidos, los pasa al **Validador de Datagramas** para verificar su integridad.
- También orquesta la distribución del datagrama validado hacia los demás módulos del sistema (almacenamiento histórico, visualización, cálculo de velocidad).

#### `<<component>> Validador de Datagramas`
- Recibe datagramas del Procesador de datagramas.
- **Operación expuesta:** `validarDatagrama` — aplica las reglas de validación sobre cada datagrama recibido (verificación de formato, completitud de campos, rangos válidos de coordenadas GPS, coherencia de timestamps, etc.).
- Si el datagrama es válido, emite la operación `procesarDatagramaValido` hacia el Controlador_DataC para que proceda con el almacenamiento y el cálculo.
- Los datagramas inválidos son descartados o marcados para revisión (gestión de errores).

#### `<<component>> Controlador_DataC`
- Es el **componente orquestador del DATACENTER**.
- Recibe los datagramas válidos del Validador de Datagramas (vía `procesarDatagramaValido`).
- Coordina las operaciones de escritura y lectura sobre la base de datos operacional.
- Interactúa directamente con el artefacto:
    - `<<artifact>> MIO_Operational_DB`
        - Es la **base de datos operacional del sistema SITM-MIO**.
        - Almacena el histórico completo de datagramas GPS recibidos, los datos de rutas, buses, estaciones y los resultados de velocidades calculadas.
        - Es el único artefacto de persistencia centralizada del sistema.
        - Constituye la fuente de verdad para todos los cálculos históricos (RQ7) y para la consulta de posiciones en tiempo real (RQ4).
- Expone la operación `getData()` — utilizada por otros componentes para recuperar datos almacenados en la MIO_Operational_DB.
- También es consumido por el `CSVModule` mediante la operación `readCSVData` para cargar datos iniciales o del dataset piloto desde archivos CSV.

#### `<<component>> Calculador de velocidad`
- Componente especializado en el **cálculo de velocidades promedio por ruta**.
- Consume datos históricos de posición GPS almacenados en la MIO_Operational_DB a través del Controlador_DataC.
- **Operación expuesta:** `calcularVelocidadPromedio` — aplica la fórmula de velocidad promedio: `v = Δdistancia / Δtiempo` sobre registros GPS consecutivos válidos de un mismo bus en una misma ruta.
- Expone también la operación `calcularVelocidadPromedioPorMes` — variante que agrupa los cálculos por ruta y por mes calendario, generando la matriz de resultados `rutas × meses` requerida por el RQ7.
- Los resultados calculados son transmitidos al CCO mediante la operación `transmitirResultadosDeVelocidad` usando protocolo **TCP** a través de la WAN Network.

#### `<<component>> CSVModule`
- Componente auxiliar encargado de **leer datos desde archivos CSV** del dataset piloto (`datagrams4Pilot.csv`, `lines-241-ActiveGT.csv`, etc.).
- **Operación expuesta:** `readCSVData` — lee, parsea y carga los datos del CSV hacia el Controlador_DataC para su ingesta en la MIO_Operational_DB.
- También expone `exportResults` — permite exportar los resultados del cálculo de velocidades (u otros cálculos) en formato CSV para entrega a los operadores del CCO.
- Utilizado principalmente durante la fase piloto del proyecto, donde los datos históricos provienen de archivos CSV y no de datagramas en tiempo real.

### Protocolos de comunicación del DATACENTER
- **Entrada desde BUS:** GPRS → WAN Network → `getDatagram` en el Procesador de datagramas
- **Entrada desde SPD:** TCP → WAN Network → `getDatagram` en el Procesador de datagramas
- **Salida hacia CCO:** TCP → WAN Network → `transmitirResultadosDeVelocidad` (resultados de velocidad) y `enviarPosicionesGPS` (posiciones en tiempo real)

---

## 5. Nodo: `<<device>> CCO` (Centro de Control de Operación)

### Descripción general
Representa el **Centro de Control de Operación de Metrocali**, desde donde los operadores y controladores monitorean y gestionan toda la operación del SITM-MIO en tiempo real. Es el nodo de consumo final de la información procesada por el DATACENTER.

### Componentes internos del CCO

#### `<<component>> UI_CCO`
- Es la **interfaz de usuario del Centro de Control de Operación**, utilizada por los controladores y operadores de Metrocali.
- Permite visualizar el mapa de Cali con las posiciones en tiempo real de los buses, las estaciones y paradas.
- Permite consultar los reportes de velocidades promedio calculados.
- Interactúa con el Controlador_CCO para solicitar datos y renderizarlos.
- **Operación recibida:** `renderizarDatos` — recibe los datos procesados del Controlador_CCO y los presenta visualmente al operador.
- **Operación expuesta:** `consultarVelocidadPromedio` — permite al operador solicitar explícitamente el reporte de velocidades promedio para rutas y meses específicos.

#### `<<component>> Controlador_CCO`
- Es el **componente orquestador del nodo CCO**.
- Gestiona la recepción de datos desde el DATACENTER (posiciones GPS en tiempo real, resultados de velocidades).
- Coordina qué datos deben mostrarse en la UI_CCO y cuándo.
- Interactúa con el GestorDeVisualización para delegar la lógica de renderizado del mapa.
- Interactúa con los subcomponentes de datos de operación: `PSO`, `rutas`, `estaciones`, `buses`.
- **Operaciones consumidas:** `enviarPosicionesGPS` (recibe posiciones en tiempo real desde el DATACENTER), `transmitirResultadosDeVelocidad` (recibe resultados de velocidad desde el Calculador de velocidad del DATACENTER).

#### `<<component>> GestorDeVisualización`
- Componente especializado en **orquestar el renderizado visual** del mapa de Cali y sus elementos dinámicos.
- Recibe instrucciones del Controlador_CCO y delega las operaciones de renderizado al componente `mapaCali`.
- **Operaciones expuestas (que delega a mapaCali):**
    - `renderizarBusesEnMapa` — actualiza la posición visual de cada bus en el mapa según los datagramas GPS recibidos en tiempo real.
    - `renderizarParadasEnMapa` — muestra las paradas de las rutas sobre el mapa de Cali.
    - `renderizarEstacionesEnMapa` — muestra las estaciones fijas de las rutas sobre el mapa.
    - `renderizarMapa` — operación base que inicializa o refresca la vista completa del mapa de Cali.

#### `<<component>> mapaCali`
- Componente que contiene y gestiona el **mapa geográfico de la ciudad de Cali**.
- Almacena o referencia el artefacto:
    - `<<artifact>> mapa` — el artefacto que contiene los datos geográficos/cartográficos de la ciudad de Cali usados como base para la visualización.
- Ejecuta las operaciones de renderizado recibidas desde el GestorDeVisualización: `renderizarMapa`, `renderizarBusesEnMapa`, `renderizarParadasEnMapa`, `renderizarEstacionesEnMapa`.
- Actualiza dinámicamente los marcadores de buses en el mapa conforme llegan nuevas posiciones GPS.

#### `<<component>> PSO` (Plan de Servicios de Operación)
- Componente que representa el **Plan de Servicios de Operación**, el documento maestro que define cómo deben operar los buses del SITM-MIO.
- Contiene o referencia los subcomponentes de datos operativos:
    - `<<component>> rutas` — almacena la definición de cada ruta del SITM-MIO (secuencia de paradas, sentido, horarios, etc.).
    - `<<component>> estaciones` — almacena la información de cada estación o parada del sistema.
    - `<<component>> buses` — almacena el catálogo de buses asignados al sistema y sus metadatos.
- El Controlador_CCO consume este componente mediante las operaciones:
    - `getStations` — para obtener la lista de estaciones y sus coordenadas.
    - `getRoutes` — para obtener la definición de las rutas activas.
    - `getBuses()` — para obtener el catálogo de buses en operación.
- Esta información es esencial tanto para la visualización del mapa (saber dónde están las paradas y estaciones) como para el cálculo de velocidades (saber qué buses pertenecen a qué rutas).

### Protocolos de comunicación del CCO
- **Entrada desde DATACENTER:** TCP → WAN Network → `enviarPosicionesGPS` y `transmitirResultadosDeVelocidad`
- **Uso interno:** el Controlador_CCO consume PSO/rutas/estaciones/buses mediante `getStations`, `getRoutes`, `getBuses()`
- **Uso interno:** el Controlador_CCO llama a `renderizarDatos` sobre la UI_CCO y delega al GestorDeVisualización

---

## 6. Infraestructura de red: WAN Network

La **WAN Network** es el medio de comunicación que conecta todos los nodos físicos del sistema. Sobre ella operan múltiples protocolos según el tramo:

| Tramo | Protocolo | Operación transportada |
|---|---|---|
| BUS → DATACENTER | GPRS | `sendDatagram` (datagramas GPS de los buses) |
| SPD → DATACENTER | TCP | `transmitirPosicionesGPS` (posiciones de paradas/estaciones) |
| DATACENTER → CCO | TCP | `enviarPosicionesGPS` (posiciones en tiempo real para el mapa) |
| DATACENTER → CCO | TCP | `transmitirResultadosDeVelocidad` (resultados del Calculador de velocidad) |

La red GPRS es la más crítica y la de mayor riesgo de intermitencia, dado que conecta los buses en movimiento a través de toda la ciudad de Cali.

---

## 7. Flujo completo de datos: RQ4 – Mapa en tiempo real

El flujo que satisface el RQ4 (visualización de buses y estaciones en tiempo real) sigue este camino:

```
[Sensores físicos del bus]
    → recibirLectura
        → [Driver de sensores]
    → recibirLectura
        → [Controlador_Bus]  (agrupa datos en datagrama)
    → sendDatagram (GPRS)
        → [WAN Network]
    → getDatagram
        → [Procesador de datagramas]
    → validarDatagrama
        → [Validador de Datagramas]
    → procesarDatagramaValido
        → [Controlador_DataC]  (persiste en MIO_Operational_DB)
    → getData()
        → [Controlador_DataC]
    → enviarPosicionesGPS (TCP)
        → [WAN Network]
    → [Controlador_CCO]
    → renderizarDatos
        → [UI_CCO]
    → [GestorDeVisualización]
    → renderizarBusesEnMapa / renderizarParadasEnMapa / renderizarEstacionesEnMapa
        → [mapaCali]  (actualiza posición del bus en el mapa de Cali)
```

En paralelo, el Controlador_CCO consulta `getStations` y `getRoutes` sobre el PSO para renderizar las paradas y estaciones estáticas del mapa.

---

## 8. Flujo completo de datos: RQ7 – Velocidades promedio históricas

El flujo que satisface el RQ7 (cálculo de velocidad promedio por ruta y por mes) sigue este camino:

```
[Dataset piloto: datagrams4Pilot.csv]
    → readCSVData
        → [CSVModule]
    → readCSVData
        → [Controlador_DataC]
    → (persiste datos históricos en MIO_Operational_DB)

[Operador del CCO o proceso batch]
    → consultarVelocidadPromedio
        → [UI_CCO]
    → [Controlador_CCO]
    → [Calculador de velocidad]
    → calcularVelocidadPromedioPorMes
        → (lee histórico de posiciones GPS desde MIO_Operational_DB vía Controlador_DataC)
        → (aplica v = Δdistancia / Δtiempo sobre registros GPS consecutivos válidos, por bus, por ruta, por mes)
    → transmitirResultadosDeVelocidad (TCP)
        → [WAN Network]
    → [Controlador_CCO]
    → renderizarDatos
        → [UI_CCO]
    → exportResults (opcional, vía CSVModule)
        → [Archivo CSV de resultados para el operador]
```

---

## 9. Relaciones `<<use>>` identificadas en el diagrama

El diagrama declara explícitamente relaciones `<<use>>` entre algunos componentes, indicando dependencia de uso:

- `Controlador_CCO <<use>> PSO` — el Controlador_CCO usa el PSO para obtener rutas, estaciones y buses.
- `Controlador_DataC <<use>> MIO_Operational_DB` — el Controlador_DataC usa la base de datos operacional para leer y escribir datagramas y resultados.
- `Calculador de velocidad <<use>> Controlador_DataC` — el Calculador de velocidad usa el Controlador_DataC para acceder a los datos históricos de la MIO_Operational_DB.

---

## 10. Resumen de componentes por nodo

| Nodo | Tipo UML | Componentes internos | Artefactos |
|---|---|---|---|
| BUS | `<<device>>` | Driver de sensores, UI, Controlador_Bus | `driver-sensores.bin` (`<<Executable>>`) |
| SPD | `<<device>>` | Controlador_SPD | — |
| DATACENTER | `<<storageDevice>>` | Procesador de datagramas, Validador de Datagramas, Controlador_DataC, Calculador de velocidad, CSVModule | `MIO_Operational_DB` |
| CCO | `<<device>>` | UI_CCO, Controlador_CCO, GestorDeVisualización, mapaCali, PSO (+ rutas, estaciones, buses) | `mapa` |

---

## 11. Resumen de operaciones (mensajes/interfaces) del diagrama

| Operación | Componente origen | Componente destino | Descripción |
|---|---|---|---|
| `recibirLectura` | Driver de sensores | Controlador_Bus | Entrega lecturas de sensores al controlador del bus |
| `eventoReportado` | UI (bus) | Controlador_Bus | El conductor reporta un evento manual |
| `sendDatagram` | Controlador_Bus | WAN Network (GPRS) | Transmite el datagrama armado hacia el DATACENTER |
| `transmitirPosicionesGPS` | Controlador_SPD | WAN Network (TCP) | Transmite posición de parada/estación al DATACENTER |
| `getDatagram` | WAN Network | Procesador de datagramas | Recepción del datagrama en el DATACENTER |
| `validarDatagrama` | Procesador de datagramas | Validador de Datagramas | Valida el datagrama recibido |
| `procesarDatagramaValido` | Validador de Datagramas | Controlador_DataC | Entrega el datagrama validado para su almacenamiento |
| `getData()` | Controlador_DataC | MIO_Operational_DB | Lee datos del histórico de la base de datos |
| `readCSVData` | CSVModule | Controlador_DataC | Carga datos del dataset piloto CSV al sistema |
| `exportResults` | CSVModule | (archivo externo) | Exporta resultados del cálculo en formato CSV |
| `calcularVelocidadPromedio` | Calculador de velocidad | Controlador_DataC | Calcula velocidad promedio sobre el histórico GPS |
| `calcularVelocidadPromedioPorMes` | Calculador de velocidad | Controlador_DataC | Calcula velocidad promedio agrupada por ruta y mes |
| `transmitirResultadosDeVelocidad` | Calculador de velocidad | WAN Network (TCP) → CCO | Envía resultados de velocidad al CCO |
| `enviarPosicionesGPS` | Controlador_DataC | WAN Network (TCP) → CCO | Envía posiciones GPS en tiempo real al CCO |
| `getStations` | Controlador_CCO | PSO / estaciones | Obtiene información de estaciones |
| `getRoutes` | Controlador_CCO | PSO / rutas | Obtiene definición de rutas activas |
| `getBuses()` | Controlador_CCO | PSO / buses | Obtiene catálogo de buses en operación |
| `renderizarDatos` | Controlador_CCO | UI_CCO | Ordena renderizado de datos en la interfaz del operador |
| `consultarVelocidadPromedio` | UI_CCO | Controlador_CCO | El operador solicita el reporte de velocidades |
| `renderizarMapa` | GestorDeVisualización | mapaCali | Inicializa o refresca el mapa base de Cali |
| `renderizarBusesEnMapa` | GestorDeVisualización | mapaCali | Actualiza posición de buses en el mapa |
| `renderizarParadasEnMapa` | GestorDeVisualización | mapaCali | Muestra paradas en el mapa |
| `renderizarEstacionesEnMapa` | GestorDeVisualización | mapaCali | Muestra estaciones en el mapa |

---

*Este documento describe exhaustivamente el Diagrama de Despliegue UML del sistema de información del SITM-MIO, generado en Visual Paradigm Professional. Debe usarse como referencia arquitectónica para todas las decisiones de diseño, implementación y evaluación de atributos de calidad del sistema.*