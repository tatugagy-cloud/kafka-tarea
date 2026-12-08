"""Actividad 1 - Productor IoT.
Emite un mensaje al topic 'telemetria-iot' cada 2 segundos.
El JSON solo contiene sensor_id y temperatura (el enriquecimiento lo hace el consumidor).
"""
import json
import random
import time

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC = "telemetria-iot"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print("Productor IoT iniciado. Ctrl+C para detener.")
try:
    while True:
        mensaje = {
            "sensor_id": random.choice(["S-01", "S-02", "S-03", "S-04"]),
            "temperatura": round(random.uniform(15, 38), 1),
        }
        producer.send(TOPIC, value=mensaje)
        print(f"Enviado: {mensaje}")
        time.sleep(2)
except KeyboardInterrupt:
    print("\nDeteniendo productor...")
finally:
    producer.flush()
    producer.close()
