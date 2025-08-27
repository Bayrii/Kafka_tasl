from kafka import KafkaProducer
import json
import time
import random

# Define broker list
bootstrap_servers = ['52.0.123.29:9092', '52.0.123.29:9292', '52.0.123.29:9392']

# Create Kafka producer
producer = KafkaProducer(
    bootstrap_servers=bootstrap_servers,
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: k.encode('utf-8') if k else None,
    retries=5
)

# Topic name
topic = 'sensor-events'

sensor_ids = ["sensor-1", "sensor-2", "sensor-3"]

# Send sample messages
for i in range(10):

    sensor_id = random.choice(sensor_ids)
    event = {
        "sensor_id": sensor_id,
        "temperature": round(random.uniform(18.0, 35.0), 2),
        "humidity": round(random.uniform(30.0, 80.0), 2),
        "timestamp": time.time()
    }

    producer.send(topic, key=sensor_id, value=event)
    print(f"Sent: {event}")
    time.sleep(1)  



# Finalize
producer.flush()
producer.close()

