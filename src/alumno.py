from pyspark.sql import functions as F, Window
from comun import ROOT, crear_spark, cargar_datos

spark = crear_spark()
clientes, productos, pedidos, detalle = cargar_datos(spark)
pedidos.show(5)

# Ejercicio 1. Quédate solo con los pedidos 'completado' (validos) y calcula en
# 'lineas' el ingreso de cada línea: cantidad * precio * (1 - descuento).
# Pista: los descuentos nulos cuentan como 0 (fillna).
validos = pedidos.filter(F.col('estado')=='completado')
lineas = detalle \
    .fillna({'descuento':0}) \
    .withColumn('ingreso',F.round(F.col('cantidad')*F.col('precio')*(1-F.col('descuento')),2))

validos.show(5)
lineas.show(5)
print(validos.count())

# Ejercicio 2. Encuentra los pedidos válidos cuyo cliente no existe en 'clientes'.
# Pista: join de tipo left_anti.
huerfanos = validos.join(clientes,'cliente_id','left_anti')

huerfanos.show(5)
print(huerfanos.count())

# Ejercicio 3. Construye 'ventas': líneas + pedidos válidos + productos + clientes.
# Añade 'margen' = ingreso - coste * cantidad. Los clientes sin ciudad -> 'Desconocida'.
# Comprobación: ventas.count() debe ser igual al de lineas unidas con validos.
ventas = lineas \
    .join(validos,'pedido_id') \
    .join(productos,'producto_id') \
    .join(clientes,'cliente_id','left') \
    .withColumn('margen',F.col('ingreso')-F.col('coste')*F.col('cantidad'))

ventas.show(5)
print(ventas.count())
print(lineas.join(validos,'pedido_id').count())

# Ejercicio 4. Ingresos, margen y nº de pedidos distintos por categoría (DataFrames).
resumen = None   # TODO

# Ejercicio 5. Repite el ejercicio 4 con Spark SQL (createOrReplaceTempView) y
# calcula además los ingresos por ciudad y mes.
# Comprobación: resumen.exceptAll(sql_resumen).count() == 0

# Ejercicio 6. Top 3 productos por ingresos dentro de cada categoría (row_number).
top = None       # TODO

# Ejercicio 7. Por categoría y mes: ingresos, mes anterior (lag), variación y acumulado.
mensual = None   # TODO

# Ejercicio 8. Clasifica el margen (desconocido / negativo / <50 bajo / alto)
# con una UDF y con when/otherwise. Compara los resultados y los planes (explain).

# Ejercicio 9. Guarda 'top' y 'mensual' en Parquet dentro de output/.
# Comprobación: top_productos debe tener 9 filas.

input("Spark UI en http://localhost:4040 - pulsa Enter para salir")

spark.stop()