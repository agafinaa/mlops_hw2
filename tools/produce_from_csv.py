import argparse
import csv
import json
import uuid
from confluent_kafka import Producer

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--topic", default="transactions")
    p.add_argument("--csv", required=True)
    p.add_argument("--limit", type=int, default=50)
    args = p.parse_args()

    producer = Producer({"bootstrap.servers": args.bootstrap})

    with open(args.csv, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for i, row in enumerate(reader):
            if i >= args.limit:
                break
            row["transaction_id"] = str(uuid.uuid4())
            producer.produce(args.topic, value=json.dumps(row).encode("utf-8"))

    producer.flush()
    print("sent", min(args.limit, i + 1))


if __name__ == "__main__":
    main()
