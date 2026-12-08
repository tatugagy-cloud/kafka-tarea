"""Actividad 2 - Consumidor a MongoDB.
Lee SOLO de 'alertas-criticas' e inserta cada mensaje en la coleccion 'alertas_temperatura'.
"""
import json

from kafka import KafkaConsumer
from pymongo import MongoClient

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC = "alertas-criticas"

cliente = MongoClient("mongodb://localhost:27017")
coleccion = cliente["kafka_db"]["alertas_temperatura"]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id="grupo-mongodb",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print("Consumidor MongoDB iniciado. Esperando alertas...")
try:
    for mensaje in consumer:
        coleccion.insert_one(mensaje.value)
        print(f"Insertado en MongoDB: {mensaje.value['sensor_id']} | {mensaje.value['temperatura']}")
except KeyboardInterrupt:
    print("\nDeteniendo consumidor...")
finally:
    consumer.close()
    cliente.close()
