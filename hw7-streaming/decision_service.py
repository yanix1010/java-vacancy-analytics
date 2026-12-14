import os
import time

from confluent_kafka import Consumer, Producer

from classifier import classify
from kafka_config import (
    BOOTSTRAP_SERVERS, VACANCIES_TOPIC, ANSWERS_TOPIC,
    DECISION_GROUP, DELAY_SECONDS, MODEL_NAME,
    now, encode, decode, validate
)

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": DECISION_GROUP,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "enable.auto.offset.store": False
})

producer = Producer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "acks": "all",
    "enable.idempotence": True
})

consumer.subscribe([VACANCIES_TOPIC])

processed = 0
started = time.monotonic()

print(
    f"{now()} START pid={os.getpid()} "
    f"group={DECISION_GROUP} delay={DELAY_SECONDS}",
    flush=True
)

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            raise RuntimeError(msg.error())

        vacancy = decode(msg.value())
        validate(vacancy, "vacancies")

        t0 = time.monotonic()

        grade, work_format = classify(
            vacancy["name"], vacancy["description"]
        )

        time.sleep(DELAY_SECONDS)

        answer = {
            "vacancy_id": vacancy["vacancy_id"],
            "grade": grade,
            "work_format": work_format,
            "model": MODEL_NAME,
            "answered_at": now()
        }

        validate(answer, "answers")

        delivery = []

        def delivered(err, message):
            delivery.append(err)

        producer.produce(
            ANSWERS_TOPIC,
            key=str(answer["vacancy_id"]).encode(),
            value=encode(answer),
            callback=delivered
        )

        assert producer.flush(30) == 0
        assert delivery == [None], delivery

        offsets = consumer.commit(
            message=msg,
            asynchronous=False
        )

        assert all(o.error is None for o in offsets)

        processed += 1
        elapsed = time.monotonic() - started
        rate = processed * 60 / elapsed

        print(
            f"{now()} PROCESSED "
            f"id={answer['vacancy_id']} "
            f"grade={grade} format={work_format} "
            f"offset={msg.offset()} "
            f"committed={msg.offset() + 1} "
            f"count={processed} "
            f"seconds={time.monotonic() - t0:.3f} "
            f"rate_per_min={rate:.2f}",
            flush=True
        )

except KeyboardInterrupt:
    print(f"{now()} STOP processed={processed}", flush=True)

finally:
    consumer.close()
