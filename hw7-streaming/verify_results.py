import csv
import json
from collections import Counter

from iceberg_config import open_catalog
from kafka_config import BASE, validate

catalog = open_catalog()
table = catalog.load_table("gold.vacancy_answers")

rows = table.scan().to_arrow().to_pylist()

source = [
    json.loads(line)
    for line in (BASE / "vacancies_batch.jsonl").read_text(
        encoding="utf-8"
    ).splitlines()
]

expected_ids = {row["vacancy_id"] for row in source}
actual_ids = [row["vacancy_id"] for row in rows]

duplicates = len(actual_ids) - len(set(actual_ids))
missing = expected_ids - set(actual_ids)
unexpected = set(actual_ids) - expected_ids

for row in rows:
    validate(row, "answers")

summary = {
    "sent": len(source),
    "iceberg_rows": len(rows),
    "unique_ids": len(set(actual_ids)),
    "duplicates": duplicates,
    "missing": len(missing),
    "unexpected": len(unexpected),
    "grade_distribution": dict(
        Counter(row["grade"] for row in rows)
    ),
    "work_format_distribution": dict(
        Counter(row["work_format"] for row in rows)
    )
}

print(json.dumps(summary, ensure_ascii=False, indent=2))

assert len(rows) == len(source) == 150
assert duplicates == 0
assert not missing
assert not unexpected

columns = [
    "vacancy_id", "grade", "work_format",
    "model", "answered_at"
]

with (BASE / "answers.csv").open(
    "w", encoding="utf-8", newline=""
) as f:
    writer = csv.DictWriter(f, fieldnames=columns)
    writer.writeheader()
    writer.writerows(rows)

(BASE / "evidence" / "integrity_check.json").write_text(
    json.dumps(summary, ensure_ascii=False, indent=2),
    encoding="utf-8"
)

print("\nTable:", table.name())
print("Metadata:", table.metadata_location)
print("Snapshot:", table.current_snapshot().snapshot_id)
print("Export: answers.csv")
print("DATA INTEGRITY: PASSED")

catalog.engine.dispose()
