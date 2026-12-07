"""Actividad 1 - Consumidor IoT.

Lee del topic 'iot-datos' y guarda cada lectura en MongoDB (iot.lecturas).
"""
import json

from kafka import KafkaConsumer
from pymongo import MongoClient

BOOTSTRAP = "localhost:9092"
TOPIC = "iot-datos"

coleccion = MongoClient("mongodb://localhost:27017")["iot"]["lecturas"]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP,
    group_id="grupo-iot",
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
