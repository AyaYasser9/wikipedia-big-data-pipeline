import requests
import json
import os

from kafka import KafkaProducer

# 1. Wikimedia stream URL
WIKIMEDIA_URL = "https://stream.wikimedia.org/v2/stream/recentchange"

# 2. Kafka configuration
KAFKA_SERVER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "wiki-kafka:19092"
)

TOPIC_NAME = "wiki-recent-changes"

# 3. Create Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda x: json.dumps(
        x, ensure_ascii=False
    ).encode("utf-8"),
    acks="all",
    retries=5
)

# 4. Connect to Wikimedia
headers = {
    "User-Agent": "wiki-bigdata-project/1.0"
}

print("Connecting to Wikimedia Stream...")

try:
    response = requests.get(
        WIKIMEDIA_URL,
        headers=headers,
        stream=True,
        timeout=(10, None)
    )

    response.raise_for_status()

    print("Connected successfully!")
    print("Sending events to Kafka...")

    # 5. Read incoming events continuously
    for line in response.iter_lines():

        if not line:
            continue

        if isinstance(line, bytes):
            line = line.decode("utf-8")

        if line.startswith("data:"):

            data = line[5:].strip()

            if not data:
                continue

            try:
                event = json.loads(data)

                producer.send(
                    TOPIC_NAME,
                    value=event
                )

                print(
                    f"Sent event: {event.get('title', 'Unknown')}"
                )

            except json.JSONDecodeError:
                print("Invalid JSON event skipped")

except Exception as e:
    print(f"Error: {e}")

finally:
    producer.close()