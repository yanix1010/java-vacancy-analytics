import json
import time

from confluent_kafka import Producer

from kafka_config import (
    BASE, BOOTSTRAP_SERVERS, VACANCIES_TOPIC,
    BATCH_SIZE, now, encode, validate
)

producer = Producer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "client.id": "hw7-producer",
    "acks": "all",
    "enable.idempotence": True
})

rows = [
    json.loads(line)
    for line in (BASE / "vacancies_batch.jsonl")
    .read_text(encoding="utf-8").splitlines()
    if line.strip()
]

assert len(rows) == BATCH_SIZE

delivered = 0
errors = []

def delivery_report(err, msg):
    global delivered

    if err is not None:
        errors.append(str(err))
    else:
        delivered += 1
        print(
            f"{now()} SENT {delivered}/{BATCH_SIZE} "
            f"id={msg.key().decode()} offset={msg.offset()}",
            flush=True
        )

started = time.monotonic()

for row in rows:
    message = {
        "vacancy_id": int(row["vacancy_id"]),
        "name": row["name"],
        "description": row["description"],
        "sent_at": now()
    }

    validate(message, "vacancies")

    producer.produce(
        VACANCIES_TOPIC,
        key=str(message["vacancy_id"]).encode(),
        value=encode(message),
        callback=delivery_report
    )

    producer.flush(30)

    if errors or delivered == 0:
        raise RuntimeError(f"Delivery failed: {errors}")

remaining = producer.flush(60)

assert remaining == 0
assert not errors
assert delivered == BATCH_SIZE

print(f"Total delivered: {delivered}")
print(f"Elapsed seconds: {time.monotonic() - started:.2f}")
print("PRODUCER: PASSED")
