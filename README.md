# Evaluación Final Práctica: Apache Kafka y Spark Structured Streaming

- **Estudiante:** TU_NOMBRE_COMPLETO (GitHub: Eddi213)
- **Asignatura:** Big Data, INACAP
- **Dashboard Looker Studio (público):** URL_DEL_DASHBOARD

## Arquitectura
API Citybikes (Bicing Barcelona) → `productor_citybikes.py` → Kafka (tópico `bicing_estaciones`, 3 particiones, replicación 1) → `procesamiento_spark.py` (Spark Structured Streaming) → `resultados/indicadores.json` → Google Sheets → Looker Studio.

## Contenido
| Archivo | Descripción |
|---|---|
| `productor_citybikes.py` | Consulta periódicamente la API y publica un JSON por estación con `station_id` como clave. Muestra la partición y el offset de cada mensaje. |
| `procesamiento_spark.py` | Consume Kafka en streaming con esquema explícito y checkpoint propio, controla las observaciones repetidas, toma la última observación por estación y calcula los indicadores. |
| `resultados/indicadores.json` | Indicadores generados por Spark (corte final). |
| `resultados/indicadores.csv` | Mismos indicadores en CSV, usados para cargar Google Sheets. |
| `evidencias/kafka.png` | Tópico con 3 particiones y replicación 1, y publicación con particiones y offsets. |
| `evidencias/spark.png` | Spark procesando micro-lotes y mostrando los indicadores. |

## Cómo ejecutar
Requisitos: infraestructura Docker del repositorio (contenedores `kafka` y `spark-master` con Spark 2.4.0) y Python 3 con `requests` y `kafka-python` en un entorno virtual (no incluido en el repositorio).

1. **Crear el tópico**
   ```bash
   docker exec kafka bash -lc 'kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic bicing_estaciones --partitions 3 --replication-factor 1'
   ```
2. **Iniciar Spark Structured Streaming**
   ```bash
   docker cp procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py
   docker exec -it spark-master bash -lc '/spark/bin/spark-submit --master "local[1]" --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 /tmp/procesamiento_spark.py'
   ```
3. **Ejecutar el productor (otra terminal)**
   ```bash
   python3 -m venv .venv && source .venv/bin/activate && pip install requests kafka-python
   CICLOS=3 INTERVALO_SEG=60 python productor_citybikes.py
   ```
4. **Verificar los offsets**
   ```bash
   docker exec kafka bash -lc 'kafka-get-offsets --bootstrap-server localhost:9092 --topic bicing_estaciones'
   ```
5. **Recuperar el JSON desde el contenedor**
   ```bash
   docker cp spark-master:/tmp/evaluacion_kafka/resultados/. ./salida_spark/
   cp salida_spark/indicadores_json/part-*.json resultados/indicadores.json
   ```

## Indicadores (calculados en Spark)
- **Total de bicicletas disponibles:** suma de `num_bikes_available` usando la observación más reciente de cada estación.
- **Porcentaje de ocupación:** bicicletas disponibles / (bicicletas disponibles + espacios libres) × 100.

| Fecha del cálculo | Estaciones analizadas | Bicicletas disponibles | Espacios libres | Ocupación |
|---|---|---|---|---|
| 2026-12-01 16:52:41 | 547 | 4381 | 9165 | 32,34 % |

Verificación: 4381 / (4381 + 9165) × 100 = 32,34 %. Los mismos valores aparecen en Spark (micro-lote 3), en `indicadores.json` y en el dashboard.
