# Informe del proceso: Evaluación Final Kafka y Spark

Fecha de ejecución: 01-12-2026 (hora de Chile). Entorno: AWS EC2 con Docker (contenedores `kafka`, `zookeeper` y `spark-master` con Spark 2.4.0 / Scala 2.11).

## Actividad 1. Repositorio e infraestructura
- Fork público de `juliopez/Hadoop` en `github.com/Eddi213/Hadoop`, clonado en la EC2 y con la carpeta `Evaluacion_Kafka` (subcarpetas `resultados` y `evidencias`).
- `.gitignore` para no subir el entorno virtual ni archivos temporales.
- Verificación: `docker ps` (contenedores activos), `kafka-topics --list` (Kafka responde) y `spark-submit --version` (Spark 2.4.0).
- Red: el broker se anuncia con el ID de su contenedor, que está resuelto en `/etc/hosts` de la EC2 (IP del contenedor + ID).
- Entorno Python en `~/eval_kafka/.venv` (fuera del repositorio) con `requests` y `kafka-python`. La API Citybikes respondió HTTP 200 con 547 estaciones.

## Actividad 2. Captura y publicación en Kafka
- Tópico `bicing_estaciones` con **3 particiones** y **factor de replicación 1** (verificado con `kafka-topics --describe`).
- `productor_citybikes.py` consulta la API en ciclos periódicos (configurables con `CICLOS` e `INTERVALO_SEG`) y publica cada estación como un JSON independiente con clave `station_id` y `acks="all"`.
- Cada envío imprime la **partición** y el **offset** confirmados. Por ciclo se publicaron 547 mensajes, repartidos en `{0: 160, 1: 176, 2: 211}`.
- Se ejecutaron 5 ciclos en total (2735 mensajes). Después de los 2 primeros ciclos, el último offset publicado por partición fue 319, 351 y 421 (consecutivos y sin pérdidas), lo que se verificó también con `kafka-get-offsets`.

## Actividad 3. Spark Structured Streaming
- `readStream` desde Kafka con `startingOffsets=earliest`.
- **Esquema explícito** (`StructType`): `station_id`, `num_bikes_available`, `num_docks_available`, `last_reported` y `fecha_captura`.
- **Checkpoint propio:** `/tmp/evaluacion_kafka/checkpoint_bicing`.
- **Observaciones repetidas:** `dropDuplicates(["station_id", "last_reported"])` descarta las repeticiones exactas. En cada micro-lote, las observaciones se acumulan y se conserva solo la **más reciente por estación** (`row_number` sobre `station_id`, ordenado por `last_reported` y `fecha_captura`), de modo que ninguna estación se cuenta dos veces.
- Micro-lotes cada 30 segundos (`foreachBatch`). Spark procesó en vivo los micro-lotes 1, 2 y 3 mientras el productor publicaba.
- Problema resuelto: la imagen `spark-master` (Alpine) no incluye la librería nativa de *snappy*, y escribir parquet fallaba con `UnsatisfiedLinkError`. Se solucionó con `spark.sql.parquet.compression.codec = uncompressed`.

## Actividad 4. Indicadores
| Micro-lote | Observaciones acumuladas | Estaciones | Bicicletas | Espacios | Ocupación |
|---|---|---|---|---|---|
| 0 | 547 | 547 | 4231 | 9300 | 31,27 % |
| 1 | 1094 | 547 | 4378 | 9172 | 32,31 % |
| 2 | 1641 | 547 | 4386 | 9159 | 32,38 % |
| 3 (corte final) | 2188 | 547 | 4381 | 9165 | 32,34 % |

Aunque las observaciones se acumulan, el número de estaciones se mantiene en 547. Esto confirma que se usa una sola observación (la más reciente) por estación.

## Actividad 5. JSON
Spark escribe `indicadores_json` (y `indicadores_csv`) en cada micro-lote. Se recuperó desde el contenedor con `docker cp` y se guardó como `resultados/indicadores.json`, que se validó con `python3 -m json.tool`:
```json
{"fecha_calculo":"2026-12-01 16:52:41","estaciones_analizadas":547,"total_bicicletas_disponibles":4381,"total_espacios_libres":9165,"porcentaje_ocupacion":32.34,"micro_lote":3}
```

## Actividad 6. Google Sheets y Looker Studio
- Hoja `Bicing_Kafka_Spark_eddie`, cargada manualmente con los valores del JSON. Pestaña `Indicadores` (una fila) y pestaña `Comparacion` (bicicletas disponibles vs. espacios libres). En Sheets no se calcula nada con fórmulas.
- Dashboard "Dashboard Bicing Barcelona – Kafka y Spark": tarjeta de bicicletas disponibles (4381 unidades), tarjeta de ocupación (32,34 %), tarjeta de estaciones analizadas (547), gráfico circular de bicicletas vs. espacios, título, fuente y fecha del corte analítico. Compartido como "Cualquier usuario con el enlace puede ver".

## Actividad 7. Consistencia
| Fuente | Bicicletas | Espacios | Ocupación | Estaciones |
|---|---|---|---|---|
| Spark (micro-lote 3) | 4381 | 9165 | 32,34 % | 547 |
| indicadores.json | 4381 | 9165 | 32.34 | 547 |
| Dashboard | 4381 | 9165 | 32,34 % | 547 |
