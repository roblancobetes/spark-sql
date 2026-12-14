# Proyecto Spark SQL

Solo necesitas **Docker**. No hace falta instalar Spark, Java ni Python.

## Primera vez
```
docker compose build
```

## Trabajar
Edita `src/alumno.py` con tu editor y ejecútalo:
```
docker compose run --rm spark python src/alumno.py
```

Para probar consultas sueltas en una consola interactiva:
```
docker compose run --rm spark pyspark
>>> from comun import cargar_datos
>>> clientes, productos, pedidos, detalle = cargar_datos(spark)
```

Solución de referencia (no mirar antes de intentarlo):
```
docker compose run --rm spark python src/soluciones.py
```

Los resultados se guardan en `output/`.

## Spark UI
Está en http://localhost:4040 mientras haya una sesión activa. Ejecuta con
`--service-ports` para publicar el puerto:
```
docker compose run --rm --service-ports spark pyspark
```

## Sin Docker (opcional)
Con Java 17 y `pip install pyspark==3.5.3`, ejecuta `python src/alumno.py`.