import json
import time
import random
from kafka import KafkaProducer
from faker import Faker

KAFKA_BOOTSTRAP = 'localhost:9092'
TOPIC = 'air_quality_events'

# --- Configuration for the Test Spike ---
SPIKE_CITY = "Chicago"
SPIKE_START_TIME = None # We will set this when the script starts
SPIKE_DURATION = 60      # Spike will last for 60 seconds
SPIKE_ACTIVE = False
# -----------------------------------------


# Initialize Faker
fake = Faker()

# Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
print(f"[producer] bootstrap={KAFKA_BOOTSTRAP} topic={TOPIC}")
print("Kafka Producer for Air Quality started...")
print(f"!!! Test Spike will trigger for '{SPIKE_CITY}' in 30 seconds. !!!")

# List of 5 cities as planned
cities = ["New York", "Los Angeles", "Chicago", "Houston", "Phoenix"]

def get_sensor_data(city_name):
    """Generates a normal, fake sensor reading."""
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

def get_spike_data(city_name):
    """Generates an ANOMALOUSLY HIGH reading for our test spike."""
    print(f"*** SENDING SPIKE DATA FOR {city_name} ***")
    data = {
        "city": city_name,
        "timestamp": int(time.time()),
        "pm25": round(random.uniform(200.0, 250.0), 2), # Very high PM2.5
        "pm10": round(random.uniform(300.0, 350.0), 2), # Very high PM10
        "no2": round(random.uniform(10.0, 50.0), 2),
        "so2": round(random.uniform(0.0, 20.0), 2),
        "co": round(random.uniform(0.1, 5.0), 2)
    }
    return data

# Set the start time for the spike 30 seconds from now
SPIKE_START_TIME = int(time.time()) + 30

# Loop indefinitely
try:
    while True:
        # Check if it's time to start the spike
        current_time = int(time.time())
        if not SPIKE_ACTIVE and current_time >= SPIKE_START_TIME:
            print("="*30)
            print(f"   STARTING 60-SECOND SPIKE FOR {SPIKE_CITY}")
            print("="*30)
            SPIKE_ACTIVE = True
        
        # Check if it's time to end the spike
        if SPIKE_ACTIVE and current_time >= SPIKE_START_TIME + SPIKE_DURATION:
            print("="*30)
            print(f"   ENDING SPIKE FOR {SPIKE_CITY}")
            print("="*30)
            SPIKE_ACTIVE = False
            SPIKE_START_TIME = 9999999999 # Prevent re-triggering

        
        for city in cities:
            sensor_data = None
            
            # If the spike is active AND it's the target city, send spike data
            if SPIKE_ACTIVE and city == SPIKE_CITY:
                sensor_data = get_spike_data(city)
            else:
                sensor_data = get_sensor_data(city)
            
            # Send data to Kafka
            producer.send(
                TOPIC,
                value=sensor_data,
                key=city.encode('utf-8')
            )
            
            # Only print normal data to avoid flooding the screen
            if not (SPIKE_ACTIVE and city == SPIKE_CITY):
                print(f"Sent: {sensor_data}")
            
        # Wait for a short time before sending the next batch
        time.sleep(1) # Send data for all 5 cities every 1 second

except KeyboardInterrupt:
    print("Stopping producer...")
    producer.close()