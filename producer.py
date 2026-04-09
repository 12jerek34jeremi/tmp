import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer


TOPIC_NAME = "PSDTopic"
BOOTSTRAP_SERVERS = ["localhost:9092"]


def serializer(message: dict) -> bytes:
    return json.dumps(message).encode("utf-8")


def generate_message() -> dict:
    return {
        "user_id": random.randint(1, 100),
        "temperature": random.randint(-15, 30),
        "created_at": datetime.now().isoformat(timespec="seconds")
    }


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=serializer
    )

    print("Producent uruchomiony. Wysyłanie wiadomości do tematu PSDTopic...\n")

    try:
        while True:
            message = generate_message()

            # wysłanie wiadomości do Kafki
            future = producer.send(TOPIC_NAME, value=message)

            # oczekiwanie na potwierdzenie zapisu
            metadata = future.get(timeout=10)

            print(
                f"Wysłano: {message} | "
                f"topic={metadata.topic}, partition={metadata.partition}, offset={metadata.offset}"
            )

            time.sleep(random.randint(1, 3))

    except KeyboardInterrupt:
        print("\nZatrzymywanie producenta...")

    finally:
        producer.flush()
        producer.close()
        print("Producent zakończył pracę.")


if __name__ == "__main__":
    main()
