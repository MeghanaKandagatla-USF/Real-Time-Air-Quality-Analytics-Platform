import json
import time
import random
from kafka import KafkaProducer
from faker import Faker

# Initialize Faker
fake = Faker()

# Kafka Producer
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Kafka Producer for Air Quality started...")

# List of 5 cities as planned 
cities = ["New York", "Los Angeles", "Chicago", "Houston", "Phoenix"]

def get_sensor_data(city_name):
    """Generates a fake sensor reading."""
    data = {
        "city": city_name,
        "timestamp": int(time.time()),
        "pm25": round(random.uniform(5.0, 60.0), 2),
        "pm10": round(random.uniform(10.0, 100.0), 2),
        "no2": round(random.uniform(10.0, 50.0), 2),
        "so2": round(random.uniform(0.0, 20.0), 2),
        "co": round(random.uniform(0.1, 5.0), 2)
    }
    return data

# Loop indefinitely
try:
    while True:
        for city in cities:
            # Get data for a city
            sensor_data = get_sensor_data(city)
            
            # Send data to Kafka
            # We use 'city' as the key to ensure data for the same city
            # goes to the same Kafka partition, as planned [cite: 28]
            producer.send(
                'air_quality_events',
                value=sensor_data,
                key=city.encode('utf-8')
            )
            
            print(f"Sent: {sensor_data}")
            
        # Wait for a short time before sending the next batch
        time.sleep(1) # Send data for all 5 cities every 1 second

except KeyboardInterrupt:
    print("Stopping producer...")
    producer.close()