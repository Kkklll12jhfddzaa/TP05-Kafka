
import json
import csv
import os
from kafka import KafkaConsumer

TOPIC = "campus-sensors"
TARGET_BUILDING = "Building-A"
CSV_FILE = "campus_events.csv"

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="localhost:9092",
    auto_offset_reset="latest",
    enable_auto_commit=True,
    group_id="tp05-building-csv",
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)

total_temperature = 0
event_count = 0

# Create CSV file and write its header if it does not exist
file_exists = os.path.isfile(CSV_FILE)

csv_file = open(CSV_FILE, "a", newline="", encoding="utf-8")
csv_writer = csv.writer(csv_file)

if not file_exists or os.path.getsize(CSV_FILE) == 0:
    csv_writer.writerow([
        "event_id",
        "sensor_id",
        "temperature_c",
        "humidity_pct",
        "timestamp"
    ])
    csv_file.flush()

print("Consumer started...")
print("Filtering events for:", TARGET_BUILDING)
print("Saving accepted events to:", CSV_FILE)

try:
    for message in consumer:
        data = message.value

        if data.get("campus_building") != TARGET_BUILDING:
            continue

        temperature = data["temperature_c"]
        total_temperature += temperature
        event_count += 1
        average = total_temperature / event_count

        # Save accepted event to CSV
        csv_writer.writerow([
            data["event_id"],
            data["sensor_id"],
            temperature,
            data["humidity_pct"],
            data["timestamp"]
        ])
        csv_file.flush()

        print("--------------------------------")
        print("Event ID:", data["event_id"])
        print("Sensor:", data["sensor_id"])
        print("Building:", data["campus_building"])
        print("Temperature:", temperature, "°C")
        print("Humidity:", data["humidity_pct"], "%")
        print("Running Average:", round(average, 2), "°C")

        if temperature >= 35:
            print("WARNING: HIGH TEMPERATURE!")

except KeyboardInterrupt:
    print("\nConsumer stopped.")

finally:
    consumer.close()
    csv_file.close()
