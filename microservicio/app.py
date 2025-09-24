from fastapi import FastAPI, Request
from kafka import KafkaProducer, errors
import json
import os
import time

app = FastAPI()

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC = "patient_updates"

# Esperar a que Kafka esté disponible antes de crear el productor
while True:
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("Conectado a Kafka")
        break
    except errors.NoBrokersAvailable:
        print("Esperando a Kafka...")
        time.sleep(5)

@app.get("/")
def root():
    return {"status": "ok"}

@app.post("/callback")
async def receive_notification(request: Request):
    data = await request.json()
    producer.send(TOPIC, data)
    producer.flush()
    return {"message": "Notificación recibida", "data": data}

@app.post("/Patient")
async def create_patient(patient: dict):
    producer.send(TOPIC, patient)
    producer.flush()
    return {"message": "Paciente recibido", "patient": patient}
