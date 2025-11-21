# 🚀 RDD-Adventure: Interactive Spark RDD Learning Project

Un proyecto educativo e interactivo para aprender **Apache Spark RDD (Resilient Distributed Datasets)** mediante el análisis de viajes espaciales ficticios. Este proyecto demuestra operaciones RDD fundamentales, mejores prácticas y optimizaciones de rendimiento de manera práctica y divertida.

---

## 📚 Tabla de Contenidos

- [¿Qué son los RDDs?](#-qué-son-los-rdds)
- [Características del Proyecto](#-características-del-proyecto)
- [Estructura del Proyecto](#-estructura-del-proyecto)
- [Requisitos](#-requisitos)
- [Instalación](#-instalación)
- [Uso](#-uso)
- [Operaciones RDD Implementadas](#-operaciones-rdd-implementadas)
- [Conceptos Técnicos](#-conceptos-técnicos)
- [Mejores Prácticas](#-mejores-prácticas)
- [Flujo de Datos](#-flujo-de-datos)
- [Despliegue en Hadoop](#-despliegue-en-hadoop)
- [Troubleshooting](#-troubleshooting)

---

## 🎯 ¿Qué son los RDDs?

**Resilient Distributed Datasets (RDDs)** son la abstracción fundamental de Apache Spark para procesamiento distribuido de datos. Son colecciones inmutables de objetos particionadas a través de los nodos de un cluster.

### Características Clave:

1. **Inmutabilidad**: Una vez creado, un RDD no puede modificarse. Las transformaciones crean nuevos RDDs.

2. **Resiliencia (Fault Tolerance)**: Los RDDs pueden reconstruirse automáticamente ante fallos gracias al **lineage** (linaje).

3. **Distribución**: Los datos se particionan automáticamente a través del cluster para procesamiento paralelo.

4. **Lazy Evaluation**: Las transformaciones no se ejecutan inmediatamente, solo cuando se llama una **acción**.

5. **Persistencia**: Los RDDs pueden almacenarse en memoria para reutilización eficiente.

### Transformaciones vs Acciones:

```mermaid
graph LR
    A[Dataset Original] -->|Transformación: map| B[RDD Transformado]
    B -->|Transformación: filter| C[RDD Filtrado]
    C -->|Transformación: reduceByKey| D[RDD Agregado]
    D -->|Acción: collect| E[Resultado Final]
    
    style A fill:#e1f5ff
    style B fill:#e1f5ff
    style C fill:#e1f5ff
    style D fill:#e1f5ff
    style E fill:#c8e6c9
```

- **Transformaciones**: Operaciones lazy que definen un nuevo RDD (`map`, `filter`, `reduceByKey`)
- **Acciones**: Operaciones que disparan la ejecución y retornan resultados (`collect`, `count`, `reduce`)

---

## ✨ Características del Proyecto

### Operaciones RDD Demostradas:

#### 🔄 Transformaciones
- `map()` - Transformar cada elemento
- `filter()` - Filtrar elementos por condición
- `flatMap()` - Mapeo que retorna múltiples elementos
- `reduceByKey()` - Agregación eficiente por clave
- `mapValues()` - Transformar solo valores (mantener claves)
- `sortBy()` - Ordenamiento
- `repartition()` - Cambiar número de particiones
- `coalesce()` - Reducir particiones eficientemente
- `partitionBy()` - Particionar por clave personalizada

#### ⚡ Acciones
- `count()` - Contar elementos
- `collect()` - Recolectar todos los resultados
- `take(n)` - Tomar primeros n elementos
- `reduce()` - Agregación global
- `foreach()` - Aplicar función a cada elemento

#### 💾 Persistencia
- `cache()` - Almacenar en memoria (MEMORY_ONLY)
- `persist(level)` - Almacenar con nivel específico
- `unpersist()` - Liberar de caché

### Mejores Prácticas Implementadas:

✅ **Broadcast Variables** - Compartir datos de referencia eficientemente  
✅ **Acumuladores** - Contadores distribuidos  
✅ **Particionamiento Inteligente** - Optimizar distribución de datos  
✅ **Análisis de Lineage** - Entender dependencias y DAG  
✅ **Estrategias de Persistencia** - Cuándo y cómo cachear  
✅ **Manejo de Errores** - Validación y excepciones  

---

## 📁 Estructura del Proyecto

```
RDD-Adventure/
├── README.md                     # Esta guía completa
├── rdd_adventure.py             # Aplicación principal interactiva
├── data/
│   └── viajes.csv               # Dataset de viajes espaciales (30 registros)
└── config/
    └── spark-config.yml         # Configuración de Spark
```

### Dataset: `viajes.csv`

Contiene 30 registros de viajes espaciales ficticios con los siguientes campos:

| Campo | Descripción | Ejemplo |
|-------|-------------|---------|
| `Nave` | Nombre de la nave espacial | Enterprise |
| `Planeta_Destino` | Planeta de destino | Andromeda |
| `Tripulantes` | Número de tripulantes | 150 |
| `Duracion_Horas` | Duración del viaje en horas | 120 |
| `Combustible_Litros` | Combustible consumido | 50000 |
| `Tipo_Mision` | Tipo de misión | Exploracion |

---

## 🔧 Requisitos

### Software Necesario:

- **Python**: 3.7 o superior
- **Apache Spark**: 3.0 o superior
- **Java**: JDK 8 u 11 (requerido por Spark)

### Librerías Python:

```bash
pyspark>=3.0.0
```

---

## 🚀 Instalación

### 1. Instalar Java (si no está instalado)

```bash
# Ubuntu/Debian
sudo apt-get update
sudo apt-get install openjdk-11-jdk

# Verificar instalación
java -version
```

### 2. Instalar Apache Spark

#### Opción A: Usando PIP (recomendado para aprendizaje)

```bash
pip install pyspark
```

#### Opción B: Instalación completa

```bash
# Descargar Spark
wget https://archive.apache.org/dist/spark/spark-3.4.1/spark-3.4.1-bin-hadoop3.tgz

# Extraer
tar -xzf spark-3.4.1-bin-hadoop3.tgz
sudo mv spark-3.4.1-bin-hadoop3 /opt/spark

# Configurar variables de entorno en ~/.bashrc
export SPARK_HOME=/opt/spark
export PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin
export PYSPARK_PYTHON=python3

# Recargar configuración
source ~/.bashrc
```

### 3. Clonar/Descargar el Proyecto

```bash
cd /ruta/deseada
# El proyecto ya está en RDD-Adventure/
```

### 4. Verificar Instalación

```bash
# Verificar que PySpark está disponible
python3 -c "import pyspark; print(pyspark.__version__)"
```

---

## 🎮 Uso

### Ejecución Local (Básica)

```bash
cd RDD-Adventure
python3 rdd_adventure.py
```

### Ejecución con spark-submit (Recomendado)

```bash
cd RDD-Adventure
spark-submit rdd_adventure.py
```

### Ejecución con ruta personalizada de datos

```bash
python3 rdd_adventure.py /ruta/a/datos/personalizado.csv
```

### Interfaz Interactiva

Una vez iniciado, verás un menú como este:

```
======================================================================
                      🚀 RDD-ADVENTURE 🚀
          Análisis Interactivo de Viajes Interestelares
======================================================================

📚 MENÚ DE OPERACIONES RDD:

  1.  Contar total de viajes (count)
  2.  Filtrar viajes largos (filter)
  3.  Agrupar viajes por planeta (reduceByKey)
  4.  Duración total por tipo de misión (reduceByKey, mapValues)
  5.  Análisis con flatMap (categorías múltiples)
  6.  Demostración de persistencia (cache, persist)
  7.  Particionamiento y optimización (repartition, coalesce)
  8.  Broadcast variables (enriquecimiento de datos)
  9.  Reduce global (agregaciones)
 10.  Lineage complejo (DAG de ejecución)

  0.  Salir
```

Selecciona un número (1-10) para ejecutar la operación correspondiente.

### Monitoreo con Spark UI

Mientras la aplicación está corriendo, puedes monitorear la ejecución en:

🌐 **http://localhost:4040**

La UI muestra:
- Jobs ejecutados
- Stages y tasks
- Storage (RDDs cacheados)
- Ejecutores
- SQL queries (si aplica)

---

## 🛠️ Operaciones RDD Implementadas

### 1️⃣ Operación 1: Contar Total de Viajes

**Concepto**: Acción `count()` y acumuladores

```python
total = viajes_rdd.count()
```

**Aprenderás**:
- Cómo las acciones disparan la ejecución del DAG
- Uso de acumuladores para tracking
- Análisis de lineage básico

---

### 2️⃣ Operación 2: Filtrar Viajes Largos

**Concepto**: Transformación `filter()` con predicados

```python
viajes_largos = viajes_rdd.filter(lambda x: x[3] > 100)
```

**Aprenderás**:
- Filtrado condicional
- Diferencia entre `take()` y `collect()`
- Lazy evaluation

---

### 3️⃣ Operación 3: Agrupar por Planeta

**Concepto**: `reduceByKey()` para agregaciones

```python
conteo_por_planeta = viajes_rdd.map(lambda x: (x[1], 1)) \
                                .reduceByKey(lambda a, b: a + b)
```

**Aprenderás**:
- Operaciones clave-valor
- Por qué `reduceByKey()` es más eficiente que `groupByKey()`
- Shuffle operations

---

### 4️⃣ Operación 4: Duración Total por Tipo de Misión

**Concepto**: `mapValues()` y agregación múltiple

```python
promedios = suma_y_conteo.mapValues(lambda x: x[0] / x[1])
```

**Aprenderás**:
- Cálculo de agregaciones complejas (suma, promedio)
- Uso de `mapValues()` para eficiencia
- Tuplas como valores

---

### 5️⃣ Operación 5: FlatMap con Categorías

**Concepto**: `flatMap()` que retorna múltiples elementos

```python
categorias_rdd = viajes_rdd.flatMap(categorizar_tripulacion)
```

**Aprenderás**:
- Diferencia entre `map()` y `flatMap()`
- Generación de múltiples outputs por input
- Aplicaciones de flatMap en procesamiento de texto

---

### 6️⃣ Operación 6: Niveles de Persistencia

**Concepto**: `cache()` y `persist()` con diferentes niveles

```python
viajes_rdd.persist(StorageLevel.MEMORY_AND_DISK)
```

**Aprenderás**:
- Cuándo cachear RDDs
- Niveles de storage:
  - `MEMORY_ONLY` - Solo memoria
  - `MEMORY_AND_DISK` - Memoria con desborde a disco
  - `DISK_ONLY` - Solo disco
  - `MEMORY_ONLY_SER` - Serializado en memoria
  - `OFF_HEAP` - Fuera del heap de Java
- Impacto en rendimiento
- Cuándo usar `unpersist()`

---

### 7️⃣ Operación 7: Particionamiento

**Concepto**: `repartition()`, `coalesce()`, `partitionBy()`

```python
reparticionado = viajes_rdd.repartition(8)
coalescido = reparticionado.coalesce(2)
```

**Aprenderás**:
- Cómo afecta el particionamiento al paralelismo
- Diferencia entre `repartition()` (con shuffle) y `coalesce()` (sin shuffle)
- Particionamiento por clave con `partitionBy()`
- Regla general: 2-4 particiones por core

---

### 8️⃣ Operación 8: Broadcast Variables

**Concepto**: Variables broadcast para datos de referencia

```python
coordenadas = sc.broadcast({...})
# Usar en transformaciones
coordenadas.value.get(planeta)
```

**Aprenderás**:
- Cuándo usar broadcast variables
- Beneficios de eficiencia en red
- Limitaciones (solo lectura, tamaño)
- Casos de uso típicos

---

### 9️⃣ Operación 9: Reduce Global

**Concepto**: Acción `reduce()` para agregaciones

```python
max_duracion = duraciones.reduce(lambda a, b: max(a, b))
```

**Aprenderás**:
- Requisitos de funciones reduce (asociativa, conmutativa)
- Diferencia entre `reduce()` y `reduceByKey()`
- Agregaciones globales eficientes

---

### 🔟 Operación 10: Lineage Complejo

**Concepto**: DAG complejo con múltiples transformaciones

```python
resultado = viajes_rdd.filter(...) \
                      .map(...) \
                      .reduceByKey(...) \
                      .sortBy(...)
```

**Aprenderás**:
- Cómo Spark construye el DAG
- Narrow vs Wide dependencies
- Recuperación ante fallos usando lineage
- Optimizaciones del catalyst optimizer

---

## 📖 Conceptos Técnicos

### 🔗 Lineage (Linaje)

El lineage es el grafo de dependencias que describe cómo se construyó un RDD. Es la clave de la resiliencia de Spark.

```mermaid
graph TD
    A[textFile: viajes.csv] --> B[map: parsear_linea]
    B --> C[filter: eliminar nulls]
    C --> D[map: extraer clave-valor]
    D --> E[reduceByKey: sumar]
    E --> F[sortBy: ordenar]
    F --> G[collect: resultado]
    
    style A fill:#fff9c4
    style B fill:#e1f5ff
    style C fill:#e1f5ff
    style D fill:#e1f5ff
    style E fill:#ffccbc
    style F fill:#ffccbc
    style G fill:#c8e6c9
```

- **Amarillo**: Fuente de datos
- **Azul**: Transformaciones narrow (sin shuffle)
- **Naranja**: Transformaciones wide (con shuffle)
- **Verde**: Acción final

### 🔀 Narrow vs Wide Dependencies

#### Narrow Dependency (Dependencia Estrecha)
- Cada partición padre contribuye a **una sola** partición hija
- **No requiere shuffle** de datos entre nodos
- Ejemplos: `map()`, `filter()`, `union()`
- **Más eficiente**

```
Partición 1 → Partición 1'
Partición 2 → Partición 2'
Partición 3 → Partición 3'
```

#### Wide Dependency (Dependencia Amplia)
- Múltiples particiones padre contribuyen a una partición hija
- **Requiere shuffle** de datos (costoso)
- Ejemplos: `reduceByKey()`, `groupByKey()`, `join()`, `sortBy()`
- Crea **stage boundaries**

```
Partición 1 ┐
Partición 2 ├→ Shuffle → Nueva Partición 1'
Partición 3 ┘
```

### ⚡ Lazy Evaluation y DAG

Spark usa **lazy evaluation**: las transformaciones no se ejecutan inmediatamente.

```mermaid
sequenceDiagram
    participant User
    participant Driver
    participant DAG Scheduler
    participant Executors
    
    User->>Driver: rdd.map(...)
    Note over Driver: Registra transformación<br/>(no ejecuta)
    
    User->>Driver: rdd.filter(...)
    Note over Driver: Registra transformación<br/>(no ejecuta)
    
    User->>Driver: rdd.collect() [ACCIÓN]
    Driver->>DAG Scheduler: Construir DAG
    DAG Scheduler->>DAG Scheduler: Optimizar plan
    DAG Scheduler->>Executors: Ejecutar tasks
    Executors->>Driver: Retornar resultados
    Driver->>User: Mostrar resultados
```

**Beneficios**:
- Optimización del plan completo antes de ejecutar
- Pipelining de transformaciones
- Minimización de shuffle operations

### 💾 Niveles de Persistencia

| Nivel | Ubicación | Serializado | Replicado | Descripción |
|-------|-----------|-------------|-----------|-------------|
| `MEMORY_ONLY` | RAM | No | No | Por defecto, más rápido |
| `MEMORY_ONLY_SER` | RAM | Sí | No | Ahorra espacio, más CPU |
| `MEMORY_AND_DISK` | RAM + Disco | No | No | Desborda a disco |
| `MEMORY_AND_DISK_SER` | RAM + Disco | Sí | No | Serializado con desborde |
| `DISK_ONLY` | Disco | No | No | Solo disco, más lento |
| `MEMORY_ONLY_2` | RAM | No | Sí (2x) | Replicado para HA |
| `MEMORY_AND_DISK_2` | RAM + Disco | No | Sí (2x) | Replicado con desborde |
| `OFF_HEAP` | Memoria Off-Heap | Sí | No | Evita GC de Java |

**Cuándo usar cada uno**:
- `MEMORY_ONLY`: Default, cuando el RDD cabe en memoria
- `MEMORY_AND_DISK`: Para RDDs grandes que se reutilizan
- `_SER` variantes: Cuando el espacio en memoria es crítico
- `_2` variantes: Para alta disponibilidad
- `DISK_ONLY`: Raramente usado, solo para RDDs muy grandes

---

## 🎓 Mejores Prácticas

### 1. Persistencia Inteligente

✅ **Hacer**:
```python
# Cachear RDDs que se reutilizan múltiples veces
rdd_reutilizable = datos.filter(...).map(...).cache()
resultado1 = rdd_reutilizable.count()
resultado2 = rdd_reutilizable.collect()
```

❌ **Evitar**:
```python
# No cachear RDDs que solo se usan una vez
datos.map(...).cache().count()  # cache() innecesario
```

### 2. Preferir reduceByKey sobre groupByKey

✅ **Hacer**:
```python
# reduceByKey combina valores localmente antes del shuffle
pares.reduceByKey(lambda a, b: a + b)
```

❌ **Evitar**:
```python
# groupByKey envía todos los valores a través de la red
pares.groupByKey().mapValues(lambda vals: sum(vals))
```

**Razón**: `reduceByKey()` hace pre-agregación local, reduciendo el shuffle.

### 3. Usar Broadcast para Datos de Referencia

✅ **Hacer**:
```python
# Para datos pequeños (<2GB) que se usan en muchos nodos
lookup = sc.broadcast(diccionario_grande)
rdd.map(lambda x: lookup.value.get(x))
```

❌ **Evitar**:
```python
# No incluir datos grandes en closures
rdd.map(lambda x: diccionario_grande.get(x))  # Serializa con cada task
```

### 4. Particionamiento Apropiado

✅ **Hacer**:
```python
# Particionar antes de joins múltiples
usuarios_particionado = usuarios.partitionBy(100)
compras_particionado = compras.partitionBy(100)

# Múltiples joins son eficientes
resultado1 = usuarios_particionado.join(compras_particionado)
resultado2 = usuarios_particionado.join(otra_cosa)
```

**Regla general**: 2-4 particiones por CPU core

### 5. Evitar Collect en Datasets Grandes

✅ **Hacer**:
```python
# Usar take() para muestras
ejemplos = rdd.take(10)

# O escribir a almacenamiento distribuido
rdd.saveAsTextFile("hdfs://output")
```

❌ **Evitar**:
```python
# collect() trae TODO al driver (puede causar OOM)
todos = rdd_gigante.collect()  # ¡Peligro!
```

### 6. Liberar Caché

✅ **Hacer**:
```python
rdd_temporal.cache()
# ... usar rdd_temporal ...
rdd_temporal.unpersist()  # Liberar memoria
```

### 7. Configuración de Paralelismo

```python
# Ajustar paralelismo según cluster
conf.set("spark.default.parallelism", str(num_cores * 2))
conf.set("spark.sql.shuffle.partitions", "200")
```

---

## 🔄 Flujo de Datos

### Arquitectura de Ejecución de Spark

```mermaid
graph TB
    subgraph Driver["Driver Program"]
        A[SparkContext]
        B[DAG Scheduler]
        C[Task Scheduler]
    end
    
    subgraph Cluster["Cluster Manager"]
        D[Resource Manager]
    end
    
    subgraph Workers["Worker Nodes"]
        E1[Executor 1<br/>Cache<br/>Tasks]
        E2[Executor 2<br/>Cache<br/>Tasks]
        E3[Executor 3<br/>Cache<br/>Tasks]
    end
    
    subgraph Storage["Distributed Storage"]
        F[HDFS/S3]
    end
    
    A --> B
    B --> C
    C --> D
    D --> E1
    D --> E2
    D --> E3
    E1 <--> F
    E2 <--> F
    E3 <--> F
    
    style A fill:#4dd0e1
    style B fill:#4dd0e1
    style C fill:#4dd0e1
    style D fill:#ffb74d
    style E1 fill:#81c784
    style E2 fill:#81c784
    style E3 fill:#81c784
    style F fill:#f06292
```

### Ciclo de Vida de una Job de Spark

```mermaid
sequenceDiagram
    autonumber
    participant User
    participant Driver
    participant DAG
    participant Task
    participant Executor
    
    User->>Driver: Transformaciones (lazy)
    Note over Driver: Construye lineage
    
    User->>Driver: Acción (collect/count)
    Driver->>DAG: Crear DAG de stages
    DAG->>DAG: Optimizar plan
    DAG->>Task: Dividir en tasks
    
    loop Para cada task
        Task->>Executor: Enviar task
        Executor->>Executor: Ejecutar
        Executor->>Task: Retornar resultado
    end
    
    Task->>Driver: Agregar resultados
    Driver->>User: Mostrar resultados
```

---

## 🌐 Despliegue en Hadoop

### Paso 1: Preparar Datos en HDFS

```bash
# Copiar dataset a HDFS
hdfs dfs -mkdir -p /user/spark/rdd-adventure
hdfs dfs -put data/viajes.csv /user/spark/rdd-adventure/

# Verificar
hdfs dfs -ls /user/spark/rdd-adventure
```

### Paso 2: Modificar Ruta en Código

Editar `rdd_adventure.py`:

```python
# Cambiar de:
ruta_datos = "data/viajes.csv"

# A:
ruta_datos = "hdfs:///user/spark/rdd-adventure/viajes.csv"
```

### Paso 3: Empaquetar Aplicación (si hay dependencias)

```bash
# Si tienes dependencias externas
zip -r rdd_adventure.zip rdd_adventure.py otros_archivos.py
```

### Paso 4: Enviar con spark-submit

#### Modo Cluster (Producción)

```bash
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --driver-memory 2g \
  --executor-memory 2g \
  --executor-cores 2 \
  --num-executors 4 \
  --conf spark.default.parallelism=16 \
  rdd_adventure.py hdfs:///user/spark/rdd-adventure/viajes.csv
```

#### Modo Client (Debug)

```bash
spark-submit \
  --master yarn \
  --deploy-mode client \
  --driver-memory 2g \
  --executor-memory 2g \
  rdd_adventure.py hdfs:///user/spark/rdd-adventure/viajes.csv
```

#### Modo Standalone

```bash
spark-submit \
  --master spark://master-node:7077 \
  --executor-memory 2g \
  --total-executor-cores 8 \
  rdd_adventure.py
```

### Paso 5: Monitorear Ejecución

- **YARN Resource Manager**: http://master-node:8088
- **Spark History Server**: http://master-node:18080
- **Spark Application UI**: http://driver-node:4040 (mientras corre)

### Configuración Recomendada para Cluster

```yaml
# spark-defaults.conf
spark.master                     yarn
spark.driver.memory              4g
spark.executor.memory            4g
spark.executor.cores             4
spark.executor.instances         10
spark.default.parallelism        40
spark.sql.shuffle.partitions     40
spark.serializer                 org.apache.spark.serializer.KryoSerializer
spark.eventLog.enabled           true
spark.eventLog.dir               hdfs:///spark-logs
spark.history.fs.logDirectory    hdfs:///spark-logs
```

---

## 🐛 Troubleshooting

### Problema: "Java not found"

**Solución**:
```bash
# Instalar Java
sudo apt-get install openjdk-11-jdk

# Verificar JAVA_HOME
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
```

### Problema: "Cannot find module pyspark"

**Solución**:
```bash
# Instalar PySpark
pip install pyspark

# O especificar versión específica
pip install pyspark==3.4.1
```

### Problema: "OutOfMemoryError"

**Causas posibles**:
1. `collect()` en dataset muy grande
2. Demasiados RDDs cacheados
3. Configuración de memoria insuficiente

**Soluciones**:
```bash
# Aumentar memoria del driver
spark-submit --driver-memory 4g rdd_adventure.py

# Aumentar memoria de executors
spark-submit --executor-memory 4g rdd_adventure.py

# Liberar RDDs cacheados
rdd.unpersist()
```

### Problema: Job muy lento

**Diagnóstico**:
1. Revisar Spark UI → Stages → Tasks
2. Buscar data skew (particiones desbalanceadas)
3. Identificar shuffle operations costosas

**Soluciones**:
```python
# Aumentar paralelismo
rdd.repartition(200)

# Usar partitionBy para datos skewed
rdd.partitionBy(100, custom_partitioner)

# Cachear RDDs intermedios reutilizados
rdd.cache()
```

### Problema: "Port 4040 already in use"

**Solución**:
```python
# Cambiar puerto en configuración
conf.set("spark.ui.port", "4041")
```

### Problema: Shuffle muy lento

**Soluciones**:
```bash
# Aumentar número de shuffle partitions
--conf spark.sql.shuffle.partitions=200

# Aumentar memoria para shuffle
--conf spark.shuffle.memoryFraction=0.3

# Usar compresión
--conf spark.shuffle.compress=true
```

### Logs Útiles

```bash
# Ver logs de la aplicación
spark-submit ... 2>&1 | tee spark-app.log

# Logs de YARN
yarn logs -applicationId application_xxx_yyy

# Habilitar logging detallado
export SPARK_LOG_LEVEL=DEBUG
```

---

## 📊 Ejemplos de Salida

### Operación 3: Agrupación por Planeta

```
✨ Destinos más populares:
    1. LV-426            : 2 viaje(s)
    2. Andromeda         : 1 viaje(s)
    3. Tatooine          : 1 viaje(s)
    4. Caprica           : 1 viaje(s)
    5. Mars              : 1 viaje(s)
    
⏱️  Tiempo de ejecución: 0.1234 segundos
📊 Número de planetas distintos: 25
```

### Operación 10: Lineage Complejo

```
🔍 LINEAGE (Grafo de Dependencias del RDD)
======================================================================
(8) MapPartitionsRDD[15] at sortBy at <stdin>:1 []
 |  ShuffledRDD[14] at sortBy at <stdin>:1 []
 +-(8) MapPartitionsRDD[13] at sortBy at <stdin>:1 []
    |  MapPartitionsRDD[12] at mapValues at <stdin>:1 []
    |  ShuffledRDD[11] at reduceByKey at <stdin>:1 []
    +-(8) MapPartitionsRDD[10] at map at <stdin>:1 []
       |  MapPartitionsRDD[9] at map at <stdin>:1 []
       |  MapPartitionsRDD[8] at filter at <stdin>:1 []
       |  MapPartitionsRDD[1] at textFile at <stdin>:1 []
       |  data/viajes.csv HadoopRDD[0] at textFile at <stdin>:1 []
======================================================================
```

---

## 🎓 Recursos Adicionales

### Documentación Oficial
- [Spark RDD Programming Guide](https://spark.apache.org/docs/latest/rdd-programming-guide.html)
- [Spark Configuration](https://spark.apache.org/docs/latest/configuration.html)
- [Tuning Spark](https://spark.apache.org/docs/latest/tuning.html)

### Libros Recomendados
- "Learning Spark" by Holden Karau
- "Spark: The Definitive Guide" by Bill Chambers
- "High Performance Spark" by Holden Karau

### Tutoriales y Cursos
- [Databricks Academy](https://academy.databricks.com/)
- [Coursera: Big Data Analysis with Scala and Spark](https://www.coursera.org/learn/scala-spark-big-data)

---
## 👨‍💻 Autor

Creado para el curso de Sistemas Distribuidos - Universidad Javeriana

---


**¡Disfruta aprendiendo Spark RDD! 🎉**

Para preguntas o problemas, revisa la sección de [Troubleshooting](#-troubleshooting) o consulta la [documentación oficial de Spark](https://spark.apache.org/docs/latest/).
