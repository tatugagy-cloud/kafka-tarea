"""Actividad 1 - Consumidor IoT.
Lee de 'telemetria-iot', enriquece el mensaje con ubicacion, responsable y timestamp,
y lo guarda en MongoDB (base 'kafka_db', coleccion 'telemetria_enriquecida').
"""
import json
from datetime import datetime

from kafka import KafkaConsumer
from pymongo import MongoClient

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC = "telemetria-iot"

sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

cliente = MongoClient("mongodb://localhost:27017")
coleccion = cliente["kafka_db"]["telemetria_enriquecida"]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id="grupo-iot",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print("Consumidor IoT iniciado. Esperando mensajes...")
try:
    for mensaje in consumer:
        dato = mensaje.value
        info = sensores_info.get(dato["sensor_id"], {})
        documento = {
            "sensor_id": dato["sensor_id"],
            "temperatura": dato["temperatura"],
            "ubicacion": info.get("ubicacion", "Desconocida"),
            "responsable": info.get("responsable", "Desconocido"),
            "timestamp": datetime.now().isoformat(),
        }
        coleccion.insert_one(documento)
        print(f"Guardado en MongoDB: {documento['sensor_id']} | {documento['temperatura']} | "
              f"{documento['ubicacion']} | {documento['responsable']} | {documento['timestamp']}")
except KeyboardInterrupt:
    print("\nDeteniendo consumidor...")
finally:
    consumer.close()
    cliente.close()
