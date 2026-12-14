from pyspark.sql import functions as F, Window
from pyspark.sql.types import StringType
from comun import ROOT, crear_spark, cargar_datos

spark = crear_spark()
clientes, productos, pedidos, detalle = cargar_datos(spark)
pedidos.show(5)

# 1. Limpieza: solo pedidos completados; descuento nulo = 0; ingreso por línea
validos = pedidos.filter(F.col('estado') == 'completado')
lineas = (detalle.fillna({'descuento': 0})
          .withColumn('ingreso', F.round(F.col('cantidad') * F.col('precio') * (1 - F.col('descuento')), 2)))
lineas.show(5)

# 2. Pedidos válidos cuyo cliente no existe (left_anti)
huerfanos = validos.join(clientes, 'cliente_id', 'left_anti')
huerfanos.show(5)

# 3. Tabla de ventas (left join con clientes para no perder huérfanos)
ventas = (lineas.join(validos, 'pedido_id').join(productos, 'producto_id')
          .join(clientes, 'cliente_id', 'left')
          .fillna({'ciudad': 'Desconocida'})
          .withColumn('margen', F.round(F.col('ingreso') - F.col('coste') * F.col('cantidad'), 2)))
assert ventas.count() == lineas.join(validos, 'pedido_id').count()
ventas.show(5)

# 4. Agregación por categoría (DataFrames)
resumen = (ventas.groupBy('categoria')
           .agg(F.round(F.sum('ingreso'), 2).alias('ingresos'),
                F.round(F.sum('margen'), 2).alias('margen'),
                F.countDistinct('pedido_id').alias('pedidos')))
resumen.orderBy(F.desc('ingresos')).show()

# 5. Spark SQL
ventas.createOrReplaceTempView('ventas')
spark.sql("""SELECT ciudad, date_trunc('month', fecha) AS mes, round(sum(ingreso), 2) AS ingresos
             FROM ventas GROUP BY ciudad, date_trunc('month', fecha)
             ORDER BY ciudad, mes""").show()
sql_resumen = spark.sql("""SELECT categoria, round(sum(ingreso), 2) AS ingresos,
                                  round(sum(margen), 2) AS margen, count(DISTINCT pedido_id) AS pedidos
                           FROM ventas GROUP BY categoria""")
assert resumen.exceptAll(sql_resumen).count() == 0

# 6. Ventanas: top 3 productos por categoría
por_producto = ventas.groupBy('categoria', 'producto_id', 'producto').agg(F.sum('ingreso').alias('ingresos'))
w = Window.partitionBy('categoria').orderBy(F.desc('ingresos'), F.asc('producto_id'))
top = por_producto.withColumn('ranking', F.row_number().over(w)).filter('ranking <= 3')
top.show()

# 7. Ventanas: evolución mensual (lag, variación, acumulado)
mensual = (ventas.withColumn('mes', F.trunc('fecha', 'month'))
           .groupBy('categoria', 'mes').agg(F.sum('ingreso').alias('ingresos')))
wm = Window.partitionBy('categoria').orderBy('mes')
mensual = (mensual
           .withColumn('anterior', F.lag('ingresos').over(wm))
           .withColumn('variacion', F.col('ingresos') - F.col('anterior'))
           .withColumn('acumulado', F.sum('ingresos').over(
               wm.rowsBetween(Window.unboundedPreceding, Window.currentRow))))
mensual.show()

# 8. UDF (User-Defined Function ) frente a funciones nativas
def clasificar(margen):
    if margen is None: return 'desconocido'
    if margen < 0: return 'negativo'
    if margen < 50: return 'bajo'
    return 'alto'

clasificar_udf = F.udf(clasificar, StringType())
con_udf = ventas.withColumn('nivel', clasificar_udf('margen'))
con_nativa = ventas.withColumn('nivel',
    F.when(F.col('margen').isNull(), 'desconocido')
     .when(F.col('margen') < 0, 'negativo')
     .when(F.col('margen') < 50, 'bajo')
     .otherwise('alto'))

clasificar_udf = F.udf(clasificar, StringType())
nativa = (F.when(F.col('margen').isNull(), 'desconocido')
           .when(F.col('margen') < 0, 'negativo')
           .when(F.col('margen') < 50, 'bajo')
           .otherwise('alto'))

con_udf = ventas.withColumn('nivel', clasificar_udf('margen'))
con_nativa = ventas.withColumn('nivel', nativa)

# Planes de ejecución: busca BatchEvalPython en el de la UDF
con_udf.select('nivel').explain('formatted')
con_nativa.select('nivel').explain('formatted')

# ¿Coinciden? Ambas columnas sobre las mismas filas, contando las que difieren
comparacion = (ventas.withColumn('nivel_udf', clasificar_udf('margen'))
                     .withColumn('nivel_nativa', nativa))
diferencias = comparacion.filter(
    ~F.col('nivel_udf').eqNullSafe(F.col('nivel_nativa'))).count()

print(f"Filas con resultado distinto entre UDF y nativa: {diferencias}")
print("¿Coinciden?", diferencias == 0)

# 9. Escritura en Parquet
top.write.mode('overwrite').parquet(str(ROOT / 'output/top_productos'))
mensual.write.mode('overwrite').parquet(str(ROOT / 'output/mensual'))
assert spark.read.parquet(str(ROOT / 'output/top_productos')).count() == 9

# 10. Se muestra el puerto para que se puedan consultar los datos obtenidos
print(spark.sparkContext.uiWebUrl)
print("Spark UI: http://localhost:4040")

try:
    input("Pulsa Enter para salir... ")
except EOFError:
    # Sin terminal interactiva: esperamos 10 minutos para poder abrir la UI
    import time
    time.sleep(600)

spark.stop()