import os
import sys

# Spark lanza procesos Python para las UDF. Forzamos que use el mismo intérprete
# que ejecuta el script (en Windows, 'python' puede apuntar al stub de la Store).
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

from pathlib import Path
from pyspark.sql import SparkSession

# Raíz del proyecto, calculada desde este fichero: funciona en Docker y en local
ROOT = Path(__file__).resolve().parent.parent

def crear_spark():
    spark = (SparkSession.builder.master('local[2]').appName('EcommerceAula')
             .config('spark.sql.shuffle.partitions', '4').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    return spark

def leer(spark, nombre, schema):
    return spark.read.option('header', True).schema(schema).csv(str(ROOT / 'data/raw' / nombre))

def cargar_datos(spark):
    """Devuelve clientes, productos, pedidos, detalle."""
    clientes = leer(spark, 'clientes.csv', 'cliente_id INT, nombre STRING, ciudad STRING')
    productos = leer(spark, 'productos.csv', 'producto_id INT, producto STRING, categoria STRING, coste DOUBLE')
    pedidos = leer(spark, 'pedidos.csv', 'pedido_id INT, cliente_id INT, fecha DATE, estado STRING')
    detalle = leer(spark, 'detalle.csv', 'pedido_id INT, producto_id INT, cantidad INT, precio DOUBLE, descuento DOUBLE')
    return clientes, productos, pedidos, detalle