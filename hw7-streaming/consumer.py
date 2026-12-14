import pyarrow as pa

from confluent_kafka import Consumer
from iceberg_config import open_catalog
from kafka_config import (
    BOOTSTRAP_SERVERS, ANSWERS_TOPIC,
    SINK_GROUP, BATCH_SIZE, now, decode, validate
)

TABLE_NAME = "gold.vacancy_answers"

schema = pa.schema([
    pa.field("vacancy_id", pa.int64(), nullable=False),
    pa.field("grade", pa.string(), nullable=False),
    pa.field("work_format", pa.string(), nullable=False),
    pa.field("model", pa.string(), nullable=False),
    pa.field("answered_at", pa.string(), nullable=False)
])

catalog = open_catalog()

table = catalog.create_table_if_not_exists(
    TABLE_NAME,
    schema=schema,
    properties={"format-version": "2"}
)

existing = {
    row["vacancy_id"]
    for row in table.scan(
        selected_fields=("vacancy_id",)
    ).to_arrow().to_pylist()
}

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": SINK_GROUP,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "enable.auto.offset.store": False
})

consumer.subscribe([ANSWERS_TOPIC])

print(f"{now()} SINK START", flush=True)
print(f"Table: {TABLE_NAME}", flush=True)
print(f"Existing rows: {len(existing)}", flush=True)

duplicates = 0

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            raise RuntimeError(msg.error())

        answer = decode(msg.value())
        validate(answer, "answers")

        vid = answer["vacancy_id"]

        if vid not in existing:
            table.append(
                pa.Table.from_pylist([answer], schema=schema)
            )
            existing.add(vid)
            status = "SAVED"
        else:
            duplicates += 1
            status = "DUPLICATE_SKIPPED"

        offsets = consumer.commit(
            message=msg,
            asynchronous=False
        )

        assert all(o.error is None for o in offsets)

        print(
            f"{now()} {status} id={vid} "
            f"offset={msg.offset()} "
            f"total={len(existing)}/{BATCH_SIZE}",
            flush=True
        )

except KeyboardInterrupt:
    print(f"{now()} SINK STOP", flush=True)

finally:
    print(f"Unique rows: {len(existing)}", flush=True)
    print(f"Duplicates skipped: {duplicates}", flush=True)
    consumer.close()
    catalog.engine.dispose()
