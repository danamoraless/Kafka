"""Actividad 1 - Productor IoT.

Simula un sensor que envia una lectura JSON cada segundo al topic 'iot-datos'.
"""
import json
import random
import time
from datetime import datetime

from kafka import KafkaProducer

BOOTSTRAP = "localhost:9092"
TOPIC = "iot-datos"
SENSORES = ["S-01", "S-02", "S-03", "S-04", "S-05"]

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"Enviando lecturas a '{TOPIC}'. Ctrl+C para detener.")
try:
    while True:
        lectura = {
            "sensor_id": random.choice(SENSORES),
            "temperatura": round(random.uniform(20, 40), 2),
            "humedad": round(random.uniform(30, 80), 2),
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
        producer.send(TOPIC, lectura)
        print("Enviado:", lectura)
        time.sleep(1)
except KeyboardInterrupt:
    pass
finally:
    producer.flush()
    producer.close()
