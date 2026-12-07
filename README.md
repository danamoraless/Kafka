# Kafka: procesamiento de datos en tiempo real

Practicas con Apache Kafka (modo KRaft), MongoDB y Spark Structured Streaming.

## Preparacion

```bash
docker compose up -d          # Kafka (localhost:9092) y MongoDB (localhost:27017)
pip install -r requirements.txt
```

Para apagar todo: `docker compose down`.

## Actividad 1: Kafka a MongoDB

| Script | Que hace |
|---|---|
| `productor_iot.py` | Simula sensores y publica una lectura JSON por segundo en el topic `iot-datos`. |
| `consumidor_iot.py` | Consume `iot-datos` y guarda cada lectura en MongoDB (`iot.lecturas`). |

Orden: `python consumidor_iot.py` y en otra terminal `python productor_iot.py`.

## Actividad 2: Filtro de alertas

| Script | Que hace |
|---|---|
| `productor_sensor.py` | Publica lecturas (sensor_id, temperatura, timestamp) en el topic `sensores`. |
| `filtro_alertas.py` | Consume `sensores`, deja pasar solo temperatura > 30 y lo publica en `alertas`. |
| `consumidor_mongodb.py` | Consume `alertas` y lo guarda en MongoDB (`iot.alertas`). |

Orden: `consumidor_mongodb.py`, `filtro_alertas.py` y `productor_sensor.py`, cada uno en su terminal.

## Actividad 3: Spark Structured Streaming

Con `productor_sensor.py` corriendo:

| Script | Que hace |
|---|---|
| `spark_conteo.py` | Cuenta mensajes por sensor (`groupBy("sensor_id").count()`, modo `complete`). |
| `spark_ventana.py` | Temperatura media por sensor en ventana de 30 s con slide de 10 s, tiempo del evento = `timestamp` del mensaje, watermark de 30 s, modo `update`. |

```bash
python spark_conteo.py
python spark_ventana.py
```

El conector de Kafka se descarga solo y se elige segun la version de PySpark instalada (3.x o 4.x).
