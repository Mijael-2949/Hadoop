import json
import os
import time
import requests

from kafka import KafkaProducer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"

BROKER = os.getenv(
    "KAFKA_BOOTSTRAP_HOST",
    "172.27.1.16:9092"
)

TOPICO = os.environ["KAFKA_TOPIC"]

INTERVALO = int(os.getenv("INTERVALO_SEG", "60"))
CICLOS = int(os.getenv("CICLOS", "0"))

producer = KafkaProducer(
    bootstrap_servers=BROKER,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all"
)

ciclo = 0

try:
    while True:

        ciclo += 1

        respuesta = requests.get(URL, timeout=20)
        respuesta.raise_for_status()

        estaciones = respuesta.json()["data"]["stations"]

        captura = int(time.time() * 1000)

        futuros = []

        print("================================")
        print("Ciclo:", ciclo)
        print("Topico:", TOPICO)
        print("Estaciones recibidas:", len(estaciones))

        for e in estaciones:

            if any(e.get(k) is None for k in (
                "station_id",
                "num_bikes_available",
                "num_docks_available",
                "last_reported"
            )):
                continue

            registro = {
                "station_id": str(e["station_id"]),
                "num_bikes_available": int(e["num_bikes_available"]),
                "num_docks_available": int(e["num_docks_available"]),
                "last_reported": int(e["last_reported"]),
                "fecha_captura": captura
            }

            futuro = producer.send(
                TOPICO,
                key=registro["station_id"],
                value=registro
            )

            futuros.append((registro, futuro))

        producer.flush()

        for i, (registro, futuro) in enumerate(futuros):

            resultado = futuro.get(timeout=30)

            if i < 10:
                print(
                    "Estacion:", registro["station_id"],
                    "Particion:", resultado.partition,
                    "Offset:", resultado.offset
                )

        print("Mensajes publicados:", len(futuros))

        if CICLOS and ciclo >= CICLOS:
            break

        time.sleep(INTERVALO)

except KeyboardInterrupt:
    print("Productor detenido")

finally:
    producer.flush()
    producer.close()
