"""Actividad 2 - Filtro de alertas.

Consume 'sensores', deja pasar solo temperatura > 30 y lo reenvia a 'alertas'.
"""
import json

from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP = "localhost:9092"
TOPIC_ENTRADA = "sensores"
TOPIC_SALIDA = "alertas"
UMBRAL = 30

consumer = KafkaConsumer(
    TOPIC_ENTRADA,
    bootstrap_servers=BOOTSTRAP,
    group_id="grupo-filtro",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"Filtrando '{TOPIC_ENTRADA}' (temperatura > {UMBRAL}) hacia '{TOPIC_SALIDA}'.")
try:
    for msg in consumer:
        lectura = msg.value
        if lectura["temperatura"] > UMBRAL:
            producer.send(TOPIC_SALIDA, lectura)
            print("ALERTA:", lectura)
        else:
            print("Descartado:", lectura)
except KeyboardInterrupt:
    pass
finally:
    producer.flush()
    consumer.close()
    producer.close()
