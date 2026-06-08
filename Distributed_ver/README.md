# Distributed_ver — Arquitectura Distribuida SITM

Estructura modular con 5 componentes independientes comunicados vía Ice RPC.

```
Distributed_ver/
├── slice/           → Genera stubs Java desde SITM.ice
├── data-center/     → Sirve CSV por particiones (puerto 10001)
├── spd/             → Calcula velocidades (puerto 10000)
├── cco/             → Agrega y consulta resultados (puerto 10002)
└── bus-simulator/   → Lee CSV y simula datagramas
```

## Componentes

### 1. **slice** - Generador de interfaces Ice
```bash
cd slice
../gradlew build
```
Genera los stubs Java desde `SITM.ice` en `build/generated/sources/`.

### 2. **data-center** - Servidor de datos
```bash
cd data-center
../gradlew build
../gradlew run
```
**Puertos:** 10001 (Ice)  
**Responsabilidades:**
- Particiona CSV en offsets para N nodos SPD
- Sirve `getPartition()` y `getActiveRoutes()`

**Clases principales:**
- `DataCenter.java` - Aplicación Ice
- `DataCenterServiceI.java` - Implementación de servicios
- `FilePartitioner.java` - Particiona archivos

### 3. **spd** - Procesamiento de velocidades
```bash
cd spd
../gradlew build
../gradlew run
```
**Puertos:** 10000 (Ice)  
**Responsabilidades:**
- Recibe `processPartition(jobId, csvPath, offsets)`
- Procesa rango de bytes con `WorkerTask`
- Envía resultados a CCO

**Clases principales:**
- `SPD.java` - Aplicación Ice
- `SPDServiceI.java` - Implementación
- `WorkerTask.java` - Pipeline de velocidad optimizado (copia desde Concurrent_ver)
- `LocalProcessor.java` - Lee partición y dispara WorkerTask
- `GeoConstants.java` - Constantes de geo (LAT_TO_M, MAX_SPEED_MS, etc.)
- `RouteMonthKey.java` - Clave de agregación (lineId, yearMonth)

### 4. **cco** - Central de Consultas y Operaciones
```bash
cd cco
../gradlew build
../gradlew run
```
**Puertos:** 10002 (Ice)  
**Responsabilidades:**
- Orquesta el job: llama DataCenter → particiona → dispara SPDs
- Recibe resultados de todos los SPDs
- Agrega en mapa global (resultados finales)
- Sirve `queryResults(jobId)`

**Clases principales:**
- `CCO.java` - Aplicación Ice (coordinator)
- `CCOServiceI.java` - Servicios (submitResults, queryResults)
- `ResultAggregator.java` - Agrega resultados parciales
- `UI_CCO.java` - CLI para consultar

### 5. **bus-simulator** - Simulador de datagramas
```bash
cd bus-simulator
../gradlew build
../gradlew run <csv> [nodos_spd]
```
Lee el CSV localmente y simula envío de datagramas (uso futuro).

---

## Compilar todo

```bash
cd Distributed_ver
./gradlew.bat clean build
```

---

## Ejecutar en laboratorio

### Máquina 1 (data-center)
```bash
# x104m03
cd data-center
java -jar build/libs/data-center-1.0-SNAPSHOT.jar data/datagrams4Pilot.csv
```

### Máquina 2 (spd-1)
```bash
# x205m03
cd spd
java -jar build/libs/spd-1.0-SNAPSHOT.jar --id spd-1 --data-center x104m03:10001
```

### Máquina 3 (spd-2)
```bash
# x206m03
cd spd
java -jar build/libs/spd-1.0-SNAPSHOT.jar --id spd-2 --data-center x104m03:10001
```

### Máquina 1 (cco, después de SPDs)
```bash
# x104m03
cd cco
java -jar build/libs/cco-1.0-SNAPSHOT.jar --spds spd-1@x205m03:10000 spd-2@x206m03:10000
```

### CLI de Consulta
```bash
cd cco
java co.sitm.cco.UI_CCO job-123
```

---

## Archivos de configuración Ice

Cada módulo tiene un `.cfg`:
- `data-center/DataCenter.cfg` - Puerto 10001
- `spd/SPD.cfg` - Puerto 10000
- `cco/CCO.cfg` - Puerto 10002
- `bus-simulator/BusSimulator.cfg` - Sin puerto Ice

---

## Notas

- `SITM.ice` define las interfaces compartidas
- Cada módulo genera stubs desde `slice` al compilar
- Los offsets se calculan en bytes para garantizar alineación
- Los resultados se agregan por (lineId, yearMonth)

