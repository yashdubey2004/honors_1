from kafka import KafkaProducer
import requests
import json
import time

KAFKA_BROKER = "localhost:9092"
TOPIC_RAW = "api-raw-data"
CITIES = [
    {"name": "London", "lat": 51.5074, "lon": 0.1278},
    {"name": "New York", "lat": 40.7128, "lon": -74.0060},
    {"name": "Tokyo", "lat": 35.6895, "lon": 139.6917},
]
API_BASE_URL = "https://api.open-meteo.com/v1/forecast"

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)


def fetch_and_send_weather():
    print(f"--- Fetching data at {time.strftime('%H:%M:%S')} ---")
    for city in CITIES:
        try:
            params = {
                "latitude": city["lat"],
                "longitude": city["lon"],
                "current": "temperature_2m,weathercode,windspeed_10m",
                "timezone": "auto",
            }

            response = requests.get(API_BASE_URL, params=params)
            response.raise_for_status()
            weather_data = response.json()

            weather_data["city_name"] = city["name"]
            weather_data["ingestion_timestamp_utc"] = time.time()

            producer.send(
                TOPIC_RAW, key=city["name"].encode("utf-8"), value=weather_data
            ).get(timeout=10)

            print(f"✅ Sent raw data for {city['name']}")

        except Exception as e:
            print(f"❌ Error for {city['name']}: {e}")

        time.sleep(2)


if __name__ == "__main__":
    while True:
        fetch_and_send_weather()
        time.sleep(30)  
        raise KeyboardInterrupt("producer stopped by user")