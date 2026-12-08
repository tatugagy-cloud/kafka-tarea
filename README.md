# Kafka: actividades de streaming (Productores, Consumidores, MongoDB y Spark)

Entorno: Kafka (modo KRaft) y MongoDB en Docker. Los scripts corren en Python en la máquina local
y se conectan a `localhost:9092` (Kafka) y `localhost:27017` (MongoDB).

## Preparación

```bash
docker compose up -d
pip install -r requirements.txt

docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-iot
docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-bruta
docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic alertas-criticas
```

## Actividad 1: Enriquecimiento de datos en vuelo

| Script | Qué hace |
|---|---|
| `productor_iot.py` | Envía cada 2 s a `telemetria-iot` un JSON con `sensor_id` (S-01 a S-04) y `temperatura` (15 a 38 °C). |
| `consumidor_iot.py` | Lee el topic, agrega `ubicacion`, `responsable` y `timestamp` con un diccionario de metadatos y guarda el documento en MongoDB (`kafka_db.telemetria_enriquecida`). |

## Actividad 2: Pipeline de dos topics

`productor_sensor.py` → `telemetria-bruta` → `filtro_alertas.py` → `alertas-criticas` → `consumidor_mongodb.py` → MongoDB

| Script | Qué hace |
|---|---|
| `productor_sensor.py` | Envía cada segundo a `telemetria-bruta` un JSON con `sensor_id`, `temperatura` y `timestamp`. |
| `filtro_alertas.py` | Consume `telemetria-bruta`; si la temperatura es mayor a 30 °C la re-publica en `alertas-criticas`, si no la descarta. |
| `consumidor_mongodb.py` | Lee solo `alertas-criticas` e inserta en `kafka_db.alertas_temperatura`. |

## Actividad 3: Spark Structured Streaming

Requiere que el pipeline de la Actividad 2 esté corriendo (productor y filtro).

| Script | Qué hace |
|---|---|
| `spark_conteo.py` | Cuenta alertas por sensor (`outputMode complete`) y las imprime en consola cada 5 s. |
| `spark_ventana.py` | Temperatura media por sensor con ventana de 30 s y slide de 10 s, usando el timestamp del mensaje, watermark de 30 s y `outputMode update`. |

## Utilidad

`verificar_mongo.py` muestra el contenido de las colecciones y comprueba que `alertas_temperatura` no tenga temperaturas menores o iguales a 30.
