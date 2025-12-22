import os
import json
import time
from confluent_kafka import Consumer, Producer, KafkaException
from catboost import CatBoostClassifier
from preprocessing import preprocess_one

BOOTSTRAP = os.getenv("BOOTSTRAP", "kafka:9092")
IN_TOPIC = os.getenv("IN_TOPIC", "transactions")
OUT_TOPIC = os.getenv("OUT_TOPIC", "scores")
MODEL_PATH = os.getenv("MODEL_PATH", "/app/models/model.cbm")
THRESHOLD = float(os.getenv("THRESHOLD", "0.5"))


def wait_for_kafka(bootstrap_servers, max_retries=30, delay=2):
    for attempt in range(max_retries):
        try:
            producer = Producer({"bootstrap.servers": bootstrap_servers})
            producer.list_topics(timeout=5)
            print("Kafka готов!")
            return True
        except KafkaException as e:
            print(f"Попытка {attempt + 1}/{max_retries}: Kafka еще не готов - {e}")
            time.sleep(delay)
    raise Exception("Не удалось подключиться к Kafka")


def main():
    print("Загрузка модели...")
    model = CatBoostClassifier()
    model.load_model(MODEL_PATH, format="cbm")

    print("Ожидание готовности Kafka...")
    wait_for_kafka(BOOTSTRAP)

    consumer = Consumer({"bootstrap.servers": BOOTSTRAP,
                         "group.id": "fraud-detector",
                         "auto.offset.reset": "earliest"})
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    consumer.subscribe([IN_TOPIC])
    print("fraud-detector started")

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("kafka error:", msg.error())
            continue

        payload = json.loads(msg.value().decode("utf-8"))
        tx_id = payload.get("transaction_id", "")
        features_df = preprocess_one(payload)
        score = float(model.predict_proba(features_df)[0][1])
        fraud_flag = int(score >= THRESHOLD)
        out = {"transaction_id": tx_id, "score": score, "fraud_flag": fraud_flag}
        producer.produce(OUT_TOPIC, value=json.dumps(out).encode("utf-8"))
        producer.flush()
        print("OK", out)


if __name__ == "__main__":
    main()
