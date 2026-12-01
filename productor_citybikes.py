"""
Evaluación Final Kafka - Actividad 2
Consulta periódicamente la API Citybikes (Bicing, Barcelona) y publica
cada estación como un mensaje JSON independiente en Kafka, usando
station_id como clave.
"""
import json
import os
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "bicing_estaciones")
INTERVALO_SEG = int(os.getenv("INTERVALO_SEG", "60"))   # tiempo entre consultas
CICLOS = int(os.getenv("CICLOS", "5"))                  # cantidad de consultas


def obtener_estaciones():
    respuesta = requests.get(URL, timeout=20)
    respuesta.raise_for_status()
    return respuesta.json().get("data", {}).get("stations", [])


def a_entero(valor):
    try:
        return int(valor)
    except (TypeError, ValueError):
        return None


def publicar_ciclo(productor, numero_ciclo):
    estaciones = obtener_estaciones()
    fecha_captura = int(time.time())
    print("\n=== Ciclo %d | %s | estaciones recibidas: %d ===" % (
        numero_ciclo,
        datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        len(estaciones)))

    publicados = 0
    por_particion = {}
    for est in estaciones:
        station_id = est.get("station_id")
        bicis = a_entero(est.get("num_bikes_available"))
        espacios = a_entero(est.get("num_docks_available"))
        if station_id is None or bicis is None or espacios is None:
            continue
        registro = {
            "station_id": str(station_id),
            "num_bikes_available": bicis,
            "num_docks_available": espacios,
            "last_reported": a_entero(est.get("last_reported")),
            "fecha_captura": fecha_captura,
        }
        meta = productor.send(
            TOPICO, key=registro["station_id"], value=registro
        ).get(timeout=20)
        publicados += 1
        por_particion[meta.partition] = por_particion.get(meta.partition, 0) + 1
        print("Publicado station_id=%s | bicis=%d | espacios=%d | particion=%d | offset=%d" % (
            registro["station_id"], bicis, espacios, meta.partition, meta.offset))

    productor.flush()
    print("Ciclo %d terminado. Publicados: %d | por particion: %s" % (
        numero_ciclo, publicados, dict(sorted(por_particion.items()))))
    return publicados


def main():
    productor = KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
    )
    total = 0
    try:
        for ciclo in range(1, CICLOS + 1):
            try:
                total += publicar_ciclo(productor, ciclo)
            except requests.RequestException as error:
                print("Error consultando la API:", error)
            if ciclo < CICLOS:
                print("Esperando %d segundos para la siguiente consulta..." % INTERVALO_SEG)
                time.sleep(INTERVALO_SEG)
    except KeyboardInterrupt:
        print("\nDetenido por el usuario.")
    finally:
        productor.flush()
        productor.close()
    print("\nPublicacion finalizada. Total de mensajes enviados:", total)


if __name__ == "__main__":
    main()
