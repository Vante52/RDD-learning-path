#!/bin/bash
# Quick Start Script for RDD-Adventure
# Este script facilita el inicio rápido del proyecto

echo "🚀 RDD-Adventure - Quick Start"
echo "======================================"
echo ""

# Verificar que Python3 está instalado
if ! command -v python3 &> /dev/null; then
    echo "❌ Error: Python3 no está instalado"
    echo "   Instala Python3: sudo apt-get install python3"
    exit 1
fi

echo "✓ Python3 encontrado: $(python3 --version)"

# Verificar que PySpark está instalado
if ! python3 -c "import pyspark" 2>/dev/null; then
    echo "⚠️  PySpark no está instalado"
    echo "   Instalando PySpark..."
    pip install pyspark
    if [ $? -ne 0 ]; then
        echo "❌ Error: No se pudo instalar PySpark"
        echo "   Intenta manualmente: pip install pyspark"
        exit 1
    fi
fi

echo "✓ PySpark instalado"
echo ""

# Verificar que el archivo de datos existe
if [ ! -f "data/viajes.csv" ]; then
    echo "❌ Error: No se encuentra data/viajes.csv"
    exit 1
fi

echo "✓ Dataset encontrado: $(wc -l < data/viajes.csv) líneas"
echo ""

echo "🎮 Iniciando RDD-Adventure..."
echo "   • Spark UI estará disponible en: http://localhost:4040"
echo "   • Presiona Ctrl+C para salir"
echo ""
echo "======================================"
echo ""

# Ejecutar la aplicación
python3 rdd_adventure.py

echo ""
echo "👋 ¡Gracias por usar RDD-Adventure!"
