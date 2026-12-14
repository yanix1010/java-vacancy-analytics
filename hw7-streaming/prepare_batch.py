import json
from pathlib import Path
from collections import Counter

from iceberg_config import open_catalog

BASE = Path(__file__).resolve().parent
LIMIT = 150

catalog = open_catalog()

silver = catalog.load_table("silver.java_vacancies")
bronze = catalog.load_table("bronze.vacancies")

silver_rows = silver.scan(
    selected_fields=("vacancy_id", "name", "published_date")
).to_arrow().to_pylist()

silver_ids = {int(row["vacancy_id"]) for row in silver_rows}

assert len(silver_rows) == len(silver_ids)

descriptions = {}
conflicts = set()

for batch in bronze.scan(
    selected_fields=("vacancy_id", "description")
).to_arrow_batch_reader():
    for row in batch.to_pylist():
        try:
            vid = int(row["vacancy_id"])
        except (ValueError, TypeError):
            continue

        if vid not in silver_ids:
            continue

        description = row["description"]

        if vid in descriptions and descriptions[vid] != description:
            conflicts.add(vid)

        descriptions[vid] = description

assert not conflicts, "Неоднозначные описания в Bronze"

missing = silver_ids - descriptions.keys()
assert not missing, "Не найдены описания для части вакансий"

assert all(row["published_date"] is not None for row in silver_rows)

ordered = sorted(
    silver_rows,
    key=lambda row: (
        row["published_date"],
        int(row["vacancy_id"])
    ),
    reverse=True
)

seen = set()
unique = []

for row in ordered:
    vid = int(row["vacancy_id"])
    description = descriptions[vid]

    if description in seen:
        continue

    seen.add(description)

    unique.append({
        "vacancy_id": vid,
        "name": row["name"],
        "description": description,
        "published_date": row["published_date"].isoformat()
    })

selected = unique[:LIMIT]

assert len(selected) == LIMIT
assert len({r["vacancy_id"] for r in selected}) == LIMIT
assert len({r["description"] for r in selected}) == LIMIT
assert all(isinstance(r["description"], str) for r in selected)

keys = [
    (r["published_date"], r["vacancy_id"])
    for r in selected
]

assert keys == sorted(keys, reverse=True)

with (BASE / "vacancies_batch.jsonl").open(
    "w", encoding="utf-8"
) as f:
    for row in selected:
        f.write(json.dumps(row, ensure_ascii=False) + "\n")

summary = {
    "silver_rows": len(silver_rows),
    "matched_descriptions": len(descriptions),
    "missing_descriptions": len(missing),
    "conflicting_descriptions": len(conflicts),
    "duplicate_descriptions_removed": len(ordered) - len(unique),
    "unique_descriptions": len(unique),
    "selected_rows": len(selected),
    "unique_selected_ids": len({r["vacancy_id"] for r in selected}),
    "unique_selected_descriptions": len({r["description"] for r in selected}),
    "newest_date": selected[0]["published_date"],
    "oldest_date": selected[-1]["published_date"],
    "sorted_correctly": True
}

(BASE / "evidence").mkdir(exist_ok=True)

(BASE / "evidence" / "batch_validation.json").write_text(
    json.dumps(summary, ensure_ascii=False, indent=2),
    encoding="utf-8"
)

print(json.dumps(summary, ensure_ascii=False, indent=2))

print("\nFirst five vacancies:")
for row in selected[:5]:
    print(row["published_date"], row["vacancy_id"], row["name"])

print("\nBATCH VALIDATION: PASSED")

catalog.engine.dispose()
