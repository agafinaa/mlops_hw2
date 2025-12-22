import os, json, psycopg2
from confluent_kafka import Consumer

BOOTSTRAP = os.getenv("BOOTSTRAP", "kafka:29092")
TOPIC = "scores"
DB_URL = os.getenv("DB_URL", "postgresql://user:pass@db:5432/fraud_db")


def main():
    conn = psycopg2.connect(DB_URL)
    cur = conn.cursor()
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP,
                         "group.id": "db-writer-group",
                         "auto.offset.reset": "earliest"})
    consumer.subscribe([TOPIC])

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None: continue
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue
            try:
                val = msg.value().decode("utf-8")
                if not val:
                    continue
                data = json.loads(val)

                cur.execute("INSERT INTO fraud_results (transaction_id, score, fraud_flag) VALUES (%s, %s, %s)",
                      (data["transaction_id"], data["score"], data["fraud_flag"]))
                conn.commit()
                print(f"Saved to DB: {data['transaction_id']}")
            except json.JSONDecodeError:
                print(f"Received non-json message: {msg.value()}")
            except Exception as e:
                print(f"Error processing message: {e}")

    except KeyboardInterrupt:
        pass
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()
