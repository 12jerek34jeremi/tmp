import json
from kafka import KafkaConsumer


TOPIC_NAME = "PSDTopic"
BOOTSTRAP_SERVERS = ["localhost:9092"]


def deserializer(message_bytes: bytes) -> dict:
    return json.loads(message_bytes.decode("utf-8"))


def main() -> None:
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="psd-consumer-group",
        value_deserializer=deserializer
    )

    print("Konsument uruchomiony. Oczekiwanie na wiadomości...\n")

    try:
        for message in consumer:
            print(
                f"Odebrano | "
                f"topic={message.topic}, partition={message.partition}, offset={message.offset}, "
                f"value={message.value}"
            )
    except KeyboardInterrupt:
        print("\nZatrzymywanie konsumenta...")
    finally:
        consumer.close()
        print("Konsument zakończył pracę.")


if __name__ == "__main__":
    main()
