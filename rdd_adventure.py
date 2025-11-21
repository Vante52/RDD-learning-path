#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
RDD-Adventure: Programa educativo interactivo para aprender Apache Spark RDD
mediante el análisis de viajes interestelares ficticios.

Este programa demuestra:
- Creación de RDDs desde archivos y colecciones
- Transformaciones (map, filter, flatMap, reduceByKey, etc.)
- Acciones (collect, count, take, reduce, etc.)
- Persistencia y niveles de almacenamiento
- Mejores prácticas (broadcast, particionamiento, lineage)
"""

import sys
import time
from typing import List, Tuple
from pyspark import SparkContext, SparkConf, StorageLevel
from pyspark.accumulators import Accumulator

# ============================================================================
# CONFIGURACIÓN INICIAL DE SPARK
# ============================================================================

def crear_spark_context() -> SparkContext:
    """
    Crea y configura el SparkContext con parámetros optimizados.
    
    SparkContext es el punto de entrada a Spark y representa la conexión
    al cluster de Spark. Solo puede haber un SparkContext activo por JVM.
    
    Returns:
        SparkContext configurado
    """
    conf = SparkConf() \
        .setAppName("RDD-Adventure: Interstellar Travel Analysis") \
        .setMaster("local[*]")  # local[*] usa todos los cores disponibles
    
    # Configuraciones adicionales para optimización
    conf.set("spark.driver.memory", "2g")
    conf.set("spark.executor.memory", "2g")
    conf.set("spark.default.parallelism", "4")  # Número de particiones por defecto
    conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    
    sc = SparkContext(conf=conf)
    sc.setLogLevel("WARN")  # Reducir verbosidad de logs
    
    return sc


# ============================================================================
# FUNCIONES DE UTILIDAD Y ANÁLISIS
# ============================================================================

def parsear_linea(linea: str) -> Tuple:
    """
    Parsea una línea CSV y retorna una tupla con los datos estructurados.
    
    Esta función se usa en transformaciones map() para convertir strings
    en estructuras de datos más útiles.
    
    Args:
        linea: String con formato CSV
        
    Returns:
        Tupla (nave, planeta, tripulantes, duracion, combustible, mision)
    """
    campos = linea.split(',')
    try:
        return (
            campos[0],              # Nave
            campos[1],              # Planeta destino
            int(campos[2]),         # Tripulantes
            int(campos[3]),         # Duración en horas
            int(campos[4]),         # Combustible en litros
            campos[5]               # Tipo de misión
        )
    except (ValueError, IndexError):
        # Manejar líneas malformadas (como el header)
        return None


def mostrar_lineage(rdd):
    """
    Muestra el lineage (linaje) del RDD - el grafo de dependencias.
    
    El lineage es crucial para la resiliencia de RDD: si una partición se pierde,
    Spark puede reconstruirla usando el lineage. También ayuda a entender
    las optimizaciones de ejecución.
    
    Args:
        rdd: RDD del cual mostrar el lineage
    """
    print("\n" + "="*70)
    print("🔍 LINEAGE (Grafo de Dependencias del RDD)")
    print("="*70)
    print(rdd.toDebugString().decode('utf-8'))
    print("="*70 + "\n")


def mostrar_estadisticas_particiones(rdd, nombre: str):
    """
    Muestra estadísticas sobre el particionamiento del RDD.
    
    El particionamiento es clave para el paralelismo en Spark. Entender
    cómo están distribuidos los datos ayuda a optimizar el rendimiento.
    
    Args:
        rdd: RDD a analizar
        nombre: Nombre descriptivo del RDD
    """
    num_particiones = rdd.getNumPartitions()
    print(f"\n📊 Estadísticas de '{nombre}':")
    print(f"   • Número de particiones: {num_particiones}")
    
    # Contar elementos por partición
    elementos_por_particion = rdd.mapPartitionsWithIndex(
        lambda idx, it: [(idx, sum(1 for _ in it))]
    ).collect()
    
    print(f"   • Distribución de elementos por partición:")
    for idx, count in elementos_por_particion:
        print(f"     - Partición {idx}: {count} elementos")


# ============================================================================
# OPERACIONES RDD - DEMOSTRACIÓN EDUCATIVA
# ============================================================================

class RDDAdventure:
    """
    Clase principal que encapsula todas las operaciones RDD educativas.
    
    Esta clase proporciona métodos interactivos para explorar diferentes
    aspectos de RDDs en Spark.
    """
    
    def __init__(self, sc: SparkContext, ruta_datos: str):
        """
        Inicializa RDDAdventure con el SparkContext y carga los datos.
        
        Args:
            sc: SparkContext activo
            ruta_datos: Ruta al archivo CSV con los datos de viajes
        """
        self.sc = sc
        self.ruta_datos = ruta_datos
        
        # ACUMULADOR: Variable compartida de solo escritura para contar eventos
        # Útil para debugging y conteo de eventos a través de transformaciones
        self.contador_operaciones = sc.accumulator(0)
        
        # BROADCAST VARIABLE: Diccionario de coordenadas de planetas
        # Las broadcast variables distribuyen datos de solo lectura eficientemente
        # a todos los nodos, evitando enviarlos con cada tarea
        self.coordenadas_planetas = sc.broadcast({
            'Andromeda': (2.5e6, 0, 0),
            'Tatooine': (43000, 0, 0),
            'LV-426': (39, 0, 0),
            'Persephone': (100, 0, 0),
            'Mars': (0.00024, 0, 0),
            'Caprica': (50, 0, 0),
            'Zion': (1000, 0, 0),
            'Earth': (0, 0, 0),
        })
        
        # Cargar RDD base
        self.viajes_rdd = None
        self.cargar_datos()
    
    def cargar_datos(self):
        """
        Carga los datos desde el archivo CSV y crea el RDD base.
        
        Demuestra:
        - Creación de RDD con sc.textFile()
        - Transformación map() para parsear
        - Transformación filter() para limpiar datos
        - Persistencia con cache()
        """
        print("\n🚀 Cargando datos de viajes interestelares...")
        
        # CREACIÓN DE RDD desde archivo
        # textFile() lee el archivo y crea un RDD con una línea por elemento
        # Por defecto, crea una partición por bloque HDFS (128MB)
        lineas_rdd = self.sc.textFile(self.ruta_datos)
        
        print(f"✓ Archivo cargado: {lineas_rdd.count()} líneas")
        
        # TRANSFORMACIÓN MAP: Aplicar función a cada elemento
        # map() es lazy - no se ejecuta hasta que se llama una acción
        parseado_rdd = lineas_rdd.map(parsear_linea)
        
        # TRANSFORMACIÓN FILTER: Filtrar elementos que cumplan condición
        # Eliminamos líneas malformadas (None) y el header
        self.viajes_rdd = parseado_rdd.filter(lambda x: x is not None)
        
        # PERSISTENCIA: cache() guarda el RDD en memoria
        # Equivalente a persist(StorageLevel.MEMORY_ONLY)
        # Útil cuando vamos a reutilizar el RDD múltiples veces
        self.viajes_rdd.cache()
        
        print(f"✓ Datos parseados: {self.viajes_rdd.count()} registros de viajes")
        print("✓ RDD cacheado en memoria para reutilización\n")
        
        # Mostrar información de particionamiento
        mostrar_estadisticas_particiones(self.viajes_rdd, "Viajes RDD (cacheado)")
    
    def operacion_1_contar_total(self):
        """
        Demuestra la ACCIÓN count() y el uso de acumuladores.
        
        count() es una acción que dispara la ejecución del DAG y retorna
        el número de elementos en el RDD.
        """
        print("\n" + "="*70)
        print("📝 OPERACIÓN 1: Contar total de viajes")
        print("="*70)
        
        inicio = time.time()
        
        # ACCIÓN: count()
        total = self.viajes_rdd.count()
        
        # Incrementar acumulador
        self.contador_operaciones += 1
        
        tiempo = time.time() - inicio
        
        print(f"\n✨ Total de viajes registrados: {total}")
        print(f"⏱️  Tiempo de ejecución: {tiempo:.4f} segundos")
        print(f"📊 Operaciones ejecutadas hasta ahora: {self.contador_operaciones.value}")
        
        # Mostrar lineage
        mostrar_lineage(self.viajes_rdd)
    
    def operacion_2_viajes_largos(self):
        """
        Demuestra transformación filter() con condiciones complejas.
        
        filter() retorna un nuevo RDD con solo los elementos que cumplen
        la condición especificada en la función lambda.
        """
        print("\n" + "="*70)
        print("🔭 OPERACIÓN 2: Filtrar viajes largos (>100 horas)")
        print("="*70)
        
        inicio = time.time()
        
        # TRANSFORMACIÓN: filter() - lazy evaluation
        # La función lambda recibe (nave, planeta, tripulantes, duracion, combustible, mision)
        viajes_largos = self.viajes_rdd.filter(lambda x: x[3] > 100)
        
        # ACCIÓN: take(n) - retorna los primeros n elementos
        # Más eficiente que collect() cuando solo necesitamos algunos elementos
        ejemplos = viajes_largos.take(5)
        
        # ACCIÓN: count()
        total_largos = viajes_largos.count()
        
        tiempo = time.time() - inicio
        
        print(f"\n✨ Viajes largos encontrados: {total_largos}")
        print(f"\n📋 Ejemplos de viajes largos:")
        for nave, planeta, tripulantes, duracion, combustible, mision in ejemplos:
            print(f"   • {nave} → {planeta}: {duracion} horas ({tripulantes} tripulantes)")
        
        print(f"\n⏱️  Tiempo de ejecución: {tiempo:.4f} segundos")
        
        # Mostrar lineage del nuevo RDD
        mostrar_lineage(viajes_largos)
    
    def operacion_3_agrupacion_por_planeta(self):
        """
        Demuestra reduceByKey() para agregaciones.
        
        reduceByKey() es una transformación que agrupa por clave y aplica
        una función de reducción. Es más eficiente que groupByKey() porque
        combina valores localmente antes del shuffle.
        """
        print("\n" + "="*70)
        print("🌍 OPERACIÓN 3: Agrupar y contar viajes por planeta")
        print("="*70)
        
        inicio = time.time()
        
        # TRANSFORMACIÓN: map() para crear pares (clave, valor)
        # (planeta, 1) permite contar con reduceByKey
        pares_planeta = self.viajes_rdd.map(lambda x: (x[1], 1))
        
        # TRANSFORMACIÓN: reduceByKey() - agrupa por clave y suma valores
        # La función lambda recibe dos valores y los combina
        # Spark automáticamente hace el shuffle para agrupar por planeta
        conteo_por_planeta = pares_planeta.reduceByKey(lambda a, b: a + b)
        
        # TRANSFORMACIÓN: sortBy() para ordenar por conteo descendente
        ordenado = conteo_por_planeta.sortBy(lambda x: x[1], ascending=False)
        
        # ACCIÓN: collect() - retorna todos los elementos como lista Python
        # CUIDADO: collect() trae todos los datos al driver, puede causar OOM
        resultados = ordenado.collect()
        
        tiempo = time.time() - inicio
        
        print(f"\n✨ Destinos más populares:")
        for i, (planeta, conteo) in enumerate(resultados[:10], 1):
            print(f"   {i:2d}. {planeta:20s}: {conteo} viaje(s)")
        
        print(f"\n⏱️  Tiempo de ejecución: {tiempo:.4f} segundos")
        print(f"📊 Número de planetas distintos: {len(resultados)}")
        
        mostrar_lineage(conteo_por_planeta)
    
    def operacion_4_duracion_total_por_tipo(self):
        """
        Demuestra reduceByKey() con agregación numérica.
        
        Calcula la duración total de viajes agrupada por tipo de misión.
        """
        print("\n" + "="*70)
        print("⏱️  OPERACIÓN 4: Duración total por tipo de misión")
        print("="*70)
        
        inicio = time.time()
        
        # TRANSFORMACIÓN: map() para extraer (tipo_mision, duracion)
        pares_mision_duracion = self.viajes_rdd.map(lambda x: (x[5], x[3]))
        
        # TRANSFORMACIÓN: reduceByKey() para sumar duraciones
        duracion_por_tipo = pares_mision_duracion.reduceByKey(lambda a, b: a + b)
        
        # TRANSFORMACIÓN: También calculamos el promedio usando mapValues
        # Primero convertimos duraciones a (duracion, 1) para poder contar
        con_conteo = self.viajes_rdd.map(lambda x: (x[5], (x[3], 1)))
        
        # reduceByKey sumando tanto duración como conteo
        suma_y_conteo = con_conteo.reduceByKey(
            lambda a, b: (a[0] + b[0], a[1] + b[1])
        )
        
        # TRANSFORMACIÓN: mapValues() aplica función solo a valores, no a claves
        promedio_por_tipo = suma_y_conteo.mapValues(lambda x: x[0] / x[1])
        
        # ACCIÓN: collect()
        resultados_total = duracion_por_tipo.collect()
        resultados_promedio = promedio_por_tipo.collect()
        
        tiempo = time.time() - inicio
        
        print(f"\n✨ Análisis de duración por tipo de misión:")
        print(f"\n{'Tipo de Misión':25s} {'Total (hrs)':>12s} {'Promedio (hrs)':>15s}")
        print("-" * 55)
        
        dict_promedio = dict(resultados_promedio)
        for tipo, total in sorted(resultados_total, key=lambda x: x[1], reverse=True):
            promedio = dict_promedio.get(tipo, 0)
            print(f"{tipo:25s} {total:12d} {promedio:15.2f}")
        
        print(f"\n⏱️  Tiempo de ejecución: {tiempo:.4f} segundos")
    
    def operacion_5_flatmap_tripulantes(self):
        """
        Demuestra flatMap() que puede retornar 0 o más elementos por entrada.
        
        flatMap() aplica una función que retorna un iterable y "aplana" el resultado.
        Diferencia clave con map(): map retorna 1 elemento, flatMap retorna 0+.
        """
        print("\n" + "="*70)
        print("👥 OPERACIÓN 5: Análisis con flatMap - Categorías de tripulación")
        print("="*70)
        
        inicio = time.time()
        
        def categorizar_tripulacion(viaje):
            """
            Retorna múltiples categorías para un viaje basado en tripulantes.
            
            Esto demuestra cómo flatMap puede retornar 0+ elementos.
            """
            nave, planeta, tripulantes, duracion, combustible, mision = viaje
            categorias = []
            
            if tripulantes == 1:
                categorias.append(('Solo', 1))
            elif tripulantes <= 10:
                categorias.append(('Pequeña', 1))
            elif tripulantes <= 100:
                categorias.append(('Mediana', 1))
            elif tripulantes <= 1000:
                categorias.append(('Grande', 1))
            else:
                categorias.append(('Masiva', 1))
            
            # También categorizamos por misión
            categorias.append((f'Mision_{mision}', 1))
            
            return categorias
        
        # TRANSFORMACIÓN: flatMap() - cada viaje genera múltiples categorías
        categorias_rdd = self.viajes_rdd.flatMap(categorizar_tripulacion)
        
        # TRANSFORMACIÓN: reduceByKey() para contar por categoría
        conteo_categorias = categorias_rdd.reduceByKey(lambda a, b: a + b)
        
        # ACCIÓN: collect()
        resultados = conteo_categorias.collect()
        
        tiempo = time.time() - inicio
        
        # Separar resultados
        tripulacion = [(k, v) for k, v in resultados if not k.startswith('Mision_')]
        misiones = [(k.replace('Mision_', ''), v) for k, v in resultados if k.startswith('Mision_')]
        
        print(f"\n✨ Distribución por tamaño de tripulación:")
        for categoria, conteo in sorted(tripulacion, key=lambda x: x[1], reverse=True):
            print(f"   • {categoria:10s}: {conteo} viaje(s)")
        
        print(f"\n✨ Distribución por tipo de misión:")
        for mision, conteo in sorted(misiones, key=lambda x: x[1], reverse=True)[:5]:
            print(f"   • {mision:20s}: {conteo} viaje(s)")
        
        print(f"\n⏱️  Tiempo de ejecución: {tiempo:.4f} segundos")
        print(f"\n💡 Nota: flatMap generó {categorias_rdd.count()} categorías "
              f"desde {self.viajes_rdd.count()} viajes")
    
    def operacion_6_persistencia_niveles(self):
        """
        Demuestra diferentes niveles de persistencia en Spark.
        
        persist() permite especificar cómo almacenar el RDD:
        - MEMORY_ONLY: Solo en memoria (por defecto con cache())
        - MEMORY_AND_DISK: En memoria, desborda a disco
        - DISK_ONLY: Solo en disco
        - MEMORY_ONLY_SER: Serializado en memoria (ahorra espacio)
        - OFF_HEAP: En memoria fuera del heap de Java
        """
        print("\n" + "="*70)
        print("💾 OPERACIÓN 6: Demostración de niveles de persistencia")
        print("="*70)
        
        # Crear un RDD transformado para demostrar
        viajes_enriquecidos = self.viajes_rdd.map(
            lambda x: (x[0], x[1], x[2], x[3], x[3] / 24.0)  # Agregar días
        )
        
        print("\n📝 Niveles de persistencia disponibles:")
        print("   1. MEMORY_ONLY - Solo en memoria RAM")
        print("   2. MEMORY_AND_DISK - Memoria, desborda a disco")
        print("   3. DISK_ONLY - Solo en disco")
        print("   4. MEMORY_ONLY_SER - Serializado en memoria")
        print("   5. MEMORY_AND_DISK_SER - Serializado, desborda a disco")
        
        # Demostrar MEMORY_AND_DISK
        print("\n🔧 Aplicando persist(MEMORY_AND_DISK)...")
        viajes_enriquecidos.persist(StorageLevel.MEMORY_AND_DISK)
        
        # Ejecutar acción para materializar la persistencia
        inicio = time.time()
        conteo = viajes_enriquecidos.count()
        tiempo_primera = time.time() - inicio
        
        print(f"   ✓ Primera ejecución (materialización): {tiempo_primera:.4f} segundos")
        
        # Segunda ejecución debería ser más rápida
        inicio = time.time()
        conteo = viajes_enriquecidos.count()
        tiempo_segunda = time.time() - inicio
        
        print(f"   ✓ Segunda ejecución (desde cache): {tiempo_segunda:.4f} segundos")
        print(f"   ⚡ Aceleración: {tiempo_primera/tiempo_segunda:.2f}x")
        
        # Verificar estado de persistencia
        print(f"\n📊 Estado de persistencia:")
        print(f"   • RDD ID: {viajes_enriquecidos.id()}")
        print(f"   • Nivel de storage: MEMORY_AND_DISK")
        print(f"   • Número de particiones: {viajes_enriquecidos.getNumPartitions()}")
        
        # MEJOR PRÁCTICA: Liberar memoria cuando ya no se necesita
        viajes_enriquecidos.unpersist()
        print(f"\n   ✓ RDD liberado de caché con unpersist()")
        
        print("\n💡 Mejores prácticas de persistencia:")
        print("   • Usar cache() solo para RDDs que se reutilizan")
        print("   • MEMORY_AND_DISK para datos que no caben en memoria")
        print("   • Usar unpersist() para liberar recursos")
        print("   • Serialización (_SER) ahorra memoria pero aumenta CPU")
    
    def operacion_7_particionamiento(self):
        """
        Demuestra técnicas de particionamiento y reparticionamiento.
        
        El particionamiento es crucial para el rendimiento:
        - Muy pocas particiones: poco paralelismo
        - Muchas particiones: overhead de gestión
        - Regla general: 2-4 particiones por core
        """
        print("\n" + "="*70)
        print("🔀 OPERACIÓN 7: Particionamiento y optimización")
        print("="*70)
        
        print(f"\n📊 Particionamiento actual del RDD base:")
        mostrar_estadisticas_particiones(self.viajes_rdd, "Viajes RDD original")
        
        # TRANSFORMACIÓN: repartition() - cambia el número de particiones
        # Causa un shuffle completo (costoso)
        print(f"\n🔧 Aplicando repartition(8)...")
        reparticionado = self.viajes_rdd.repartition(8)
        mostrar_estadisticas_particiones(reparticionado, "RDD reparticionado")
        
        # TRANSFORMACIÓN: coalesce() - reduce particiones sin shuffle (más eficiente)
        print(f"\n🔧 Aplicando coalesce(2)...")
        coalescido = reparticionado.coalesce(2)
        mostrar_estadisticas_particiones(coalescido, "RDD coalescido")
        
        # TRANSFORMACIÓN: partitionBy() - particiona por clave
        # Muy útil para joins y operaciones groupBy
        print(f"\n🔧 Aplicando partitionBy() por planeta...")
        pares_planeta = self.viajes_rdd.map(lambda x: (x[1], x))
        particionado_por_planeta = pares_planeta.partitionBy(4)
        
        # Verificar cómo se distribuyeron los planetas
        planetas_por_particion = particionado_por_planeta.mapPartitionsWithIndex(
            lambda idx, it: [(idx, [x[0] for x in it])]
        ).collect()
        
        print(f"\n   Distribución de planetas por partición:")
        for idx, planetas in planetas_por_particion:
            planetas_unicos = set(planetas)
            print(f"     Partición {idx}: {len(planetas)} viajes, "
                  f"{len(planetas_unicos)} planetas únicos")
        
        print("\n💡 Mejores prácticas de particionamiento:")
        print("   • Usar partitionBy() antes de múltiples joins")
        print("   • repartition() causa shuffle, usar solo si es necesario")
        print("   • coalesce() es más eficiente para reducir particiones")
        print("   • Apuntar a 2-4 particiones por core disponible")
    
    def operacion_8_broadcast_variables(self):
        """
        Demuestra el uso de broadcast variables.
        
        Broadcast variables permiten compartir datos de solo lectura
        eficientemente. Spark envía la variable a cada executor una vez,
        en lugar de enviarla con cada tarea.
        """
        print("\n" + "="*70)
        print("📡 OPERACIÓN 8: Broadcast Variables - Enriquecimiento de datos")
        print("="*70)
        
        # Ya tenemos self.coordenadas_planetas como broadcast variable
        coordenadas = self.coordenadas_planetas.value
        
        print(f"\n📋 Coordenadas de planetas (broadcast variable):")
        for planeta, coords in list(coordenadas.items())[:5]:
            print(f"   • {planeta:15s}: {coords}")
        
        inicio = time.time()
        
        # TRANSFORMACIÓN: usar broadcast variable dentro de map
        def calcular_distancia(viaje):
            """Calcula distancia basada en coordenadas broadcast."""
            nave, planeta, tripulantes, duracion, combustible, mision = viaje
            
            # Acceder a broadcast variable con .value
            coords = coordenadas.get(planeta, (0, 0, 0))
            distancia = (coords[0]**2 + coords[1]**2 + coords[2]**2) ** 0.5
            
            return (nave, planeta, distancia, duracion)
        
        viajes_con_distancia = self.viajes_rdd.map(calcular_distancia)
        
        # Calcular velocidad promedio
        def calcular_velocidad(viaje):
            nave, planeta, distancia, duracion = viaje
            if duracion > 0:
                velocidad = distancia / duracion
                return (nave, planeta, velocidad)
            return None
        
        velocidades = viajes_con_distancia.map(calcular_velocidad) \
                                         .filter(lambda x: x is not None)
        
        # ACCIÓN: collect() y analizar
        resultados = velocidades.collect()
        
        tiempo = time.time() - inicio
        
        print(f"\n✨ Velocidades calculadas (usando broadcast variables):")
        for nave, planeta, velocidad in sorted(resultados, key=lambda x: x[2], reverse=True)[:10]:
            print(f"   • {nave:25s} → {planeta:15s}: {velocidad:12.2f} ly/hora")
        
        print(f"\n⏱️  Tiempo de ejecución: {tiempo:.4f} segundos")
        
        print("\n💡 Ventajas de Broadcast Variables:")
        print("   • Datos enviados a executors una sola vez")
        print("   • Reduce tráfico de red significativamente")
        print("   • Ideal para datos de referencia pequeños (<2GB)")
        print("   • Solo lectura - no modificar desde tasks")
    
    def operacion_9_reduce_accion(self):
        """
        Demuestra la ACCIÓN reduce() para agregaciones.
        
        reduce() aplica una función asociativa y conmutativa para
        combinar todos los elementos del RDD en un solo valor.
        """
        print("\n" + "="*70)
        print("🎯 OPERACIÓN 9: reduce() - Agregación global")
        print("="*70)
        
        inicio = time.time()
        
        # Extraer solo duraciones
        duraciones = self.viajes_rdd.map(lambda x: x[3])
        
        # ACCIÓN: reduce() para encontrar máximo
        max_duracion = duraciones.reduce(lambda a, b: max(a, b))
        
        # ACCIÓN: reduce() para encontrar mínimo
        min_duracion = duraciones.reduce(lambda a, b: min(a, b))
        
        # ACCIÓN: reduce() para sumar
        suma_duracion = duraciones.reduce(lambda a, b: a + b)
        
        # Calcular promedio
        total_viajes = self.viajes_rdd.count()
        promedio = suma_duracion / total_viajes
        
        # Encontrar el viaje más largo
        viaje_mas_largo = self.viajes_rdd.reduce(
            lambda a, b: a if a[3] > b[3] else b
        )
        
        tiempo = time.time() - inicio
        
        print(f"\n✨ Estadísticas de duración de viajes:")
        print(f"   • Duración mínima: {min_duracion} horas")
        print(f"   • Duración máxima: {max_duracion} horas")
        print(f"   • Duración promedio: {promedio:.2f} horas")
        print(f"   • Duración total: {suma_duracion} horas")
        
        print(f"\n🏆 Viaje más largo:")
        nave, planeta, tripulantes, duracion, combustible, mision = viaje_mas_largo
        print(f"   • Nave: {nave}")
        print(f"   • Destino: {planeta}")
        print(f"   • Duración: {duracion} horas ({duracion/24:.1f} días)")
        print(f"   • Tripulantes: {tripulantes}")
        print(f"   • Misión: {mision}")
        
        print(f"\n⏱️  Tiempo de ejecución: {tiempo:.4f} segundos")
        
        print("\n💡 Nota sobre reduce():")
        print("   • La función debe ser asociativa: f(f(a,b),c) = f(a,f(b,c))")
        print("   • La función debe ser conmutativa: f(a,b) = f(b,a)")
        print("   • Permite paralelización eficiente")
    
    def operacion_10_lineage_complejo(self):
        """
        Demuestra lineage complejo con múltiples transformaciones encadenadas.
        
        Esta operación muestra cómo Spark construye un DAG (Directed Acyclic Graph)
        de transformaciones y cómo el lineage permite recuperación ante fallos.
        """
        print("\n" + "="*70)
        print("🔗 OPERACIÓN 10: Lineage complejo y DAG de ejecución")
        print("="*70)
        
        print("\n📝 Construyendo pipeline complejo de transformaciones...")
        
        # Pipeline complejo de transformaciones
        # 1. Filtrar viajes militares
        militares = self.viajes_rdd.filter(lambda x: x[5] == 'Militar')
        
        # 2. Extraer (nave, combustible)
        combustible_militar = militares.map(lambda x: (x[0], x[4]))
        
        # 3. Crear pares para calcular promedio
        con_contador = combustible_militar.map(lambda x: (x[0], (x[1], 1)))
        
        # 4. Reducir por nave
        totales = con_contador.reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        
        # 5. Calcular promedio
        promedios = totales.mapValues(lambda x: x[0] / x[1])
        
        # 6. Ordenar por consumo
        ordenado = promedios.sortBy(lambda x: x[1], ascending=False)
        
        print("\n🔍 Lineage del pipeline complejo:")
        mostrar_lineage(ordenado)
        
        # Ejecutar y mostrar resultados
        print("\n✨ Resultados - Consumo promedio de combustible (misiones militares):")
        resultados = ordenado.take(10)
        for nave, promedio in resultados:
            print(f"   • {nave:30s}: {promedio:12,.0f} litros/viaje")
        
        print("\n💡 Observaciones sobre el Lineage:")
        print("   • Cada línea muestra una etapa del pipeline")
        print("   • Las indentaciones muestran dependencias")
        print("   • MapPartitionsRDD es la implementación interna de map/filter")
        print("   • ShuffledRDD indica que hubo shuffle (reduceByKey, sortBy)")
        print("   • Si falla una partición, Spark puede reconstruirla desde el lineage")
        
        print("\n📊 Tipos de dependencias:")
        print("   • Narrow: Cada partición padre contribuye a una partición hija")
        print("   • Wide (shuffle): Múltiples particiones padre → una hija")
        print("   • Narrow es más eficiente (sin shuffle de red)")


# ============================================================================
# MENÚ INTERACTIVO
# ============================================================================

def mostrar_menu():
    """Muestra el menú interactivo de operaciones."""
    print("\n" + "="*70)
    print(" "*20 + "🚀 RDD-ADVENTURE 🚀")
    print(" "*10 + "Análisis Interactivo de Viajes Interestelares")
    print("="*70)
    print("\n📚 MENÚ DE OPERACIONES RDD:\n")
    print("  1.  Contar total de viajes (count)")
    print("  2.  Filtrar viajes largos (filter)")
    print("  3.  Agrupar viajes por planeta (reduceByKey)")
    print("  4.  Duración total por tipo de misión (reduceByKey, mapValues)")
    print("  5.  Análisis con flatMap (categorías múltiples)")
    print("  6.  Demostración de persistencia (cache, persist)")
    print("  7.  Particionamiento y optimización (repartition, coalesce)")
    print("  8.  Broadcast variables (enriquecimiento de datos)")
    print("  9.  Reduce global (agregaciones)")
    print(" 10.  Lineage complejo (DAG de ejecución)")
    print("\n  0.  Salir")
    print("\n" + "="*70)


def main():
    """Función principal del programa."""
    print("\n" + "🌟"*35)
    print(" "*20 + "Bienvenido a RDD-Adventure!")
    print(" "*15 + "Aprende Apache Spark RDD de forma interactiva")
    print("🌟"*35)
    
    # Verificar argumentos
    if len(sys.argv) > 1:
        ruta_datos = sys.argv[1]
    else:
        # Ruta por defecto
        ruta_datos = "data/viajes.csv"
    
    print(f"\n📂 Usando archivo de datos: {ruta_datos}")
    
    # Crear SparkContext
    print("\n⚙️  Inicializando Spark...")
    sc = crear_spark_context()
    print(f"✓ SparkContext creado: {sc.appName}")
    print(f"✓ Master: {sc.master}")
    print(f"✓ Spark UI disponible en: http://localhost:4040")
    
    try:
        # Crear instancia de RDDAdventure
        adventure = RDDAdventure(sc, ruta_datos)
        
        # Diccionario de operaciones
        operaciones = {
            '1': adventure.operacion_1_contar_total,
            '2': adventure.operacion_2_viajes_largos,
            '3': adventure.operacion_3_agrupacion_por_planeta,
            '4': adventure.operacion_4_duracion_total_por_tipo,
            '5': adventure.operacion_5_flatmap_tripulantes,
            '6': adventure.operacion_6_persistencia_niveles,
            '7': adventure.operacion_7_particionamiento,
            '8': adventure.operacion_8_broadcast_variables,
            '9': adventure.operacion_9_reduce_accion,
            '10': adventure.operacion_10_lineage_complejo,
        }
        
        # Loop del menú interactivo
        while True:
            mostrar_menu()
            
            try:
                opcion = input("\n👉 Selecciona una operación (0-10): ").strip()
                
                if opcion == '0':
                    print("\n👋 ¡Gracias por usar RDD-Adventure! ¡Hasta pronto!")
                    break
                elif opcion in operaciones:
                    operaciones[opcion]()
                    input("\n⏸️  Presiona ENTER para continuar...")
                else:
                    print("\n❌ Opción inválida. Por favor selecciona un número entre 0 y 10.")
            
            except KeyboardInterrupt:
                print("\n\n👋 Interrupción detectada. Saliendo...")
                break
            except Exception as e:
                print(f"\n❌ Error durante la operación: {str(e)}")
                print("   Puedes continuar con otra operación.")
                input("\n⏸️  Presiona ENTER para continuar...")
    
    finally:
        # Limpiar recursos
        print("\n🧹 Limpiando recursos...")
        sc.stop()
        print("✓ SparkContext detenido correctamente")


if __name__ == "__main__":
    main()
