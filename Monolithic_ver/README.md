# SITM-MIO - Procesador de Velocidad Promedio (Monolítico)

Este proyecto procesa datagramas masivos de la flota de buses del SITM-MIO para calcular la velocidad promedio real por ruta (`lineId`) y periodo mensual. El sistema utiliza una **arquitectura monolítica secuencial**, optimizada para procesar millones de registros con alta eficiencia en un solo hilo.

---

## 1. Glosario de Conceptos Clave

### ¿Qué es un "Segmento"?
Un **segmento** es la unidad básica de medida del sistema. Representa el trayecto recorrido por un bus entre dos reportes geográficos consecutivos.
*   **Cálculo**: Se genera cuando un mismo bus (`busId`) envía dos mensajes válidos. Se calcula la distancia recorrida y el tiempo transcurrido entre ambos.
*   **Importancia**: El número de segmentos indica la **fiabilidad estadística**. Una ruta con 50,000 segmentos ofrece un promedio de velocidad mucho más representativo que una con solo 10 segmentos.

### ¿Por qué varía el Tiempo de Ejecución?
El tiempo de proceso puede oscilar entre ejecuciones debido a:
1.  **Caché del S.O.**: La primera ejecución lee del disco físico (lento); las siguientes suelen leer de la memoria RAM del sistema (caché), acelerando el proceso.
2.  **Carga del Sistema**: Procesos en segundo plano (antivirus, otras apps) compiten por el ancho de banda del disco y ciclos de CPU.
3.  **Garbage Collector (GC)**: Java realiza limpiezas automáticas de memoria que pueden variar ligeramente los tiempos en milisegundos.

---

## 2. Diccionario de Datos y Uso de Campos

El procesador mapea el archivo CSV de datagramas (12 columnas) de la siguiente manera:

| Índice | Campo Original | Estado | Rol en el Algoritmo |
| :---: | :--- | :---: | :--- |
| `0-2` | Varios | Ignorado | No aportan al cálculo de velocidad. |
| **`3`** | **`odometer`** | **Ignorado** | **Descartado explícitamente** por falta de fiabilidad. |
| **`4`** | **`latitude`** | **Usado** | Posición Y actual del bus (escalada por $10^7$). |
| **`5`** | **`longitude`** | **Usado** | Posición X actual del bus (escalada por $10^7$). |
| `6` | `taskId` | Ignorado | Identificador interno de tarea. |
| **`7`** | **`lineId`** | **Usado** | Llave de agrupación (Ruta). Rango válido: **-1 a 4272**. |
| `8-9` | Varios | Ignorado | - |
| **`10`** | **`datagramDate`** | **Usado** | Timestamp del evento. Define el $\Delta t$ entre puntos. |
| **`11`** | **`busId`** | **Usado** | Llave de seguimiento para conectar el punto actual con el anterior. |

---

## 3. Algoritmo de Velocidad (Ventana Deslizante)

El sistema calcula la velocidad dividiendo la distancia recorrida por el tiempo transcurrido entre dos puntos consecutivos del mismo vehículo utilizando el siguiente proceso:

### 3.1. Procesamiento Punto a Punto (Segmentos)
Cuando llega una nueva línea del CSV, el algoritmo realiza lo siguiente:
1.  **Busca el pasado**: Verifica si ya tiene una posición previa para ese `busId`.
2.  **Verifica consistencia**: Solo calcula la velocidad si el bus sigue en la misma ruta (`lineId == prevLine`) y si el tiempo ha avanzado (`dtMs > 0`).
3.  **Filtra por tiempo**: Si entre un mensaje y otro han pasado más de 60 segundos, el segmento se descarta para evitar velocidades erróneas (ej. si el bus se apagó y volvió a encender mucho después).

### 3.2. Cálculo de la Distancia (Aproximación Euclidiana)
Para maximizar el rendimiento en trayectos cortos, se utiliza geometría plana calibrada para Cali en lugar de fórmulas trigonométricas complejas:
*   **$\Delta y$ (Latitud)**: $(lat_{actual} - lat_{previa}) \times 111,195$ metros.
*   **$\Delta x$ (Longitud)**: $(lon_{actual} - lon_{previa}) \times 111,000$ metros.
*   **Distancia ($d$)**: $\sqrt{\Delta y^2 + \Delta x^2}$.

### 3.3. Cálculo de la Velocidad y Filtros de Calidad
*   **Cálculo**: La velocidad se obtiene como $v = d / (dtMs / 1000)$.
*   **Filtros de Limpieza**:
    *   **Anomalía GPS**: Si la velocidad es $> 120$ km/h ($33.3$ m/s), el segmento se descarta.
    *   **Bus Detenido**: Si la distancia es $< 10$ metros, se asume que el bus está quieto (semáforos o paradas) y el segmento no cuenta para el promedio.

### 3.4. Agregación y Promedio Final
El programa optimiza la memoria acumulando totales en lugar de guardar cada velocidad individual:
1.  **Suma**: Añade la velocidad calculada a un acumulador global de la ruta.
2.  **Conteo**: Suma $+1$ al contador de segmentos procesados para esa ruta.
3.  **Resultado**: El promedio final se calcula como:
    $$\text{Velocidad Promedio} = \frac{\text{Suma de velocidades}}{\text{Total de segmentos}} \times 3.6 \text{ (para km/h)}$$

**Resumen del Flujo**:
> **Entrada**: Línea CSV $\rightarrow$ **Estado**: ¿Tengo dato anterior de este bus? $\rightarrow$ **Cálculo**: Distancia y tiempo entre puntos $\rightarrow$ **Filtros**: ¿Es coherente? $\rightarrow$ **Acumulación**: Sumar a la bolsa de la Ruta y del Mes.

---

## 4. Estructura de Salida y Herramientas de Consulta

El sistema genera reportes detallados y ofrece una interfaz interactiva para el análisis de datos.

### 4.1. Archivos Generados (`outputs/`)
Al finalizar el procesamiento, se crean o actualizan los siguientes archivos:
*   `velocidad_global_rutas.csv`: Un único promedio histórico por ruta.
*   `velocidad_mensual_rutas.csv`: Promedios desglosados por mes en formato de lista larga.
*   **`matriz_velocidad_rutas_meses.csv`**: Una matriz donde las filas son rutas y las columnas son meses, ideal para análisis comparativos en Excel o herramientas BI.

### 4.2. Consulta Interactiva (CLI)
Una vez generados los reportes, el programa inicia un modo de consulta en la terminal:
1.  **Búsqueda por Nombre o ID**: Puede ingresar el nombre de la ruta (ej: `T31`) o su ID numérico.
2.  **Velocidad Global**: El sistema mostrará el promedio histórico de la ruta seleccionada.
3.  **Desglose Mensual**: 
    *   Escriba `todos` para ver el promedio de cada mes procesado.
    *   Escriba un mes específico (ej: `2019-05`) para obtener el dato puntual.
4.  **Salir**: Escriba `salir` para cerrar el programa.

---

## 5. Ejecución

El proyecto utiliza **Gradle** para la gestión de dependencias y ejecución.

### Compilación y Construcción
```powershell
./gradlew build
```

### Ejecución Directa
Pase las rutas de los archivos CSV como argumentos:
```powershell
./gradlew run --args="'ruta/al/archivo/datagramas.csv' 'ruta/al/archivo/lineas.csv'"
```

> **Nota**: Asegúrese de usar comillas simples dentro de las comillas dobles si las rutas contienen espacios.

### Ejecución con JAR (Shadow)
Si prefiere usar el archivo ejecutable compilado:
```powershell
java -jar build/libs/Monolithic_ver-1.0-SNAPSHOT-all.jar "ruta/datagramas.csv" "ruta/lineas.csv"
```
