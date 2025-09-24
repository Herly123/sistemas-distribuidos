# Proyecto Sistemas Distribuidos - FHIR + Kafka + Microservicio

Este proyecto permite:

1. Configurar una Subscription en HAPI FHIR para pacientes.
2. Crear un nuevo recurso Patient.
3. Enviar notificación a Kafka.
4. Consumir notificaciones desde un microservicio FastAPI.

## Comandos importantes

Levantar servicios:

```
docker-compose up -d
```

Levantar microservicio:

```
docker exec -it microservicio bash
# pip install -r requirements.txt (si es necesario)
python app.py
```

Consumir notificaciones:

```
python consumer.py
```
