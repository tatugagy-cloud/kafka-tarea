"""Actividad 2 - Filtro de alertas (consumidor + productor).
Lee de 'telemetria-bruta'. Si temperatura > 30 re-publica en 'alertas-criticas';
si no, descarta el mensaje.
"""
import json

from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_ENTRADA = "telemetria-bruta"
TOPIC_SALIDA = "alertas-criticas"
UMBRAL = 30

consumer = KafkaConsumer(
    TOPIC_ENTRADA,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id="grupo-filtro",
    auto_offset_reset="latest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"Filtro iniciado. Reenviando a '{TOPIC_SALIDA}' si temperatura > {UMBRAL}")
try:
    for mensaje in consumer:
        dato = mensaje.value
        if dato["temperatura"] > UMBRAL:
            producer.send(TOPIC_SALIDA, value=dato)
            print(f"ALERTA reenviada: {dato}")
        else:
            print(f"Descartado (normal): {dato['sensor_id']} {dato['temperatura']}")
except KeyboardInterrupt:
    print("\nDeteniendo filtro...")
finally:
    producer.flush()
    producer.close()
    consumer.close()
