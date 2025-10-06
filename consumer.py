from kafka import KafkaConsumer
from pymongo import MongoClient
import json

KAFKA_BROKER = "localhost:9092"
TOPIC_PROCESSED = "api-processed-data"
MONGO_HOST = "localhost"
MONGO_PORT = 27017
MONGO_DB = "weather_stream_db"
MONGO_COLLECTION = "hourly_readings"
MONGO_USER = "user"
MONGO_PASS = "pass"

client = MongoClient(f"mongodb://{MONGO_USER}:{MONGO_PASS}@{MONGO_HOST}:{MONGO_PORT}/")
db = client[MONGO_DB]
collection = db[MONGO_COLLECTION]

consumer = KafkaConsumer(
    TOPIC_PROCESSED,
    bootstrap_servers=[KAFKA_BROKER],
    auto_offset_reset="latest",
    enable_auto_commit=True,
    group_id="mongo-ingestor-group",
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),
)

print(f"Listening for processed data on {TOPIC_PROCESSED}...")

try:
    for message in consumer:
        processed_record = message.value

        try:
            result = collection.insert_one(processed_record)
            print(
                f"✅ MongoDB Inserted record for {processed_record['city']} | ID: {result.inserted_id}"
            )

        except Exception as e:
            print(f"❌ Error inserting into MongoDB: {e}")

except KeyboardInterrupt:
    print("\nShutting down consumer...")
    consumer.close()