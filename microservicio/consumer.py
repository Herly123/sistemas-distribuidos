from kafka import KafkaConsumer, errors
import json
import os
import time

# Configuración de Kafka
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC = "patient_updates"

# Esperar a que Kafka esté disponible
while True:
    try:
        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=KAFKA_BROKER,
            auto_offset_reset='earliest',  # consume desde el primer mensaje
            group_id='patient-consumer',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        print("Conectado a Kafka")
        break
    except errors.NoBrokersAvailable:
        print("Esperando a Kafka...")
        time.sleep(5)

print("👀 Esperando notificaciones en Kafka...")

for message in consumer:
    print("📄 Mensaje recibido:", message.value)
