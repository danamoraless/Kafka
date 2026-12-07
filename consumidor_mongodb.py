"""Actividad 2 - Consumidor MongoDB.

Lee del topic 'alertas' y guarda cada registro en MongoDB (iot.alertas).
Como el filtro solo deja pasar temperatura > 30, la coleccion solo tendra esos.
"""
import json

from kafka import KafkaConsumer
from pymongo import MongoClient

BOOTSTRAP = "localhost:9092"
TOPIC = "alertas"

coleccion = MongoClient("mongodb://localhost:27017")["iot"]["alertas"]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP,
    group_id="grupo-mongodb",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print(f"Escuchando '{TOPIC}'. Ctrl+C para detener.")
try:
    for msg in consumer:
        coleccion.insert_one(dict(msg.value))
        print("Guardado en MongoDB:", msg.value)
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
