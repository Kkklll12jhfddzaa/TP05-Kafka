
import json
import time
import random
from datetime import datetime, timezone
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all"
)

TOPIC = "campus-sensors"

# Available campus buildings
buildings = ["Building-A", "Building-B", "Building-C"]

print("Producer started...")

try:
    for i in range(30):
        data = {
            "event_id": i + 1,
            "sensor_id": f"sensor-{random.randint(1, 4):02d}",
            "campus_building": random.choice(buildings),
            "temperature_c": round(random.uniform(18, 42), 2),
            "humidity_pct": round(random.uniform(25, 85), 2),
            "timestamp": datetime.now(timezone.utc).isoformat()
        }

        producer.send(TOPIC, value=data)
        print("Sent:", data)

        time.sleep(1)

    producer.flush()
    print("All 30 events sent successfully!")

except KeyboardInterrupt:
    print("Producer stopped.")

finally:
    producer.close()
