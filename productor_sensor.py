"""Actividad 2 - Productor de sensores.
Envia a 'telemetria-bruta' un JSON con sensor_id, temperatura (15-38) y timestamp cada segundo.
"""
import json
import random
import time
from datetime import datetime

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC = "telemetria-bruta"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print("Productor de sensores iniciado. Ctrl+C para detener.")
try:
    while True:
        mensaje = {
            "sensor_id": random.choice(["S-01", "S-02", "S-03", "S-04"]),
            "temperatura": round(random.uniform(15, 38), 1),
            "timestamp": datetime.now().isoformat(),
        }
        producer.send(TOPIC, value=mensaje)
        print(f"Enviado: {mensaje}")
        time.sleep(1)
except KeyboardInterrupt:
    print("\nDeteniendo productor...")
finally:
    producer.flush()
    producer.close()
