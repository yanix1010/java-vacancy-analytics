import re
import json
from pathlib import Path
from datetime import datetime

BASE = Path(__file__).resolve().parent
LOGS = BASE / "logs"

def parse_log(filename):
    text = (LOGS / filename).read_text()
    rows = []

    for line in text.splitlines():
        if " PROCESSED " not in line:
            continue

        rows.append({
            "offset": int(re.search(r"offset=(\d+)", line)[1]),
            "seconds": float(re.search(r"seconds=([\d.]+)", line)[1]),
            "rate": float(re.search(r"rate_per_min=([\d.]+)", line)[1])
        })

    return rows

first = parse_log("decision_part1.log")
second = parse_log("decision_part2.log")

rows = first + second
offsets = [row["offset"] for row in rows]

assert offsets == list(range(150))

active_seconds = sum(row["seconds"] for row in rows)

failure_log = (LOGS / "failure_test.log").read_text().splitlines()

stop = next(line for line in failure_log if "FORCED STOP" in line)
restart = next(line for line in failure_log if "RESTART" in line)

stop_time = datetime.fromisoformat(stop.split()[0].replace("Z", "+00:00"))
restart_time = datetime.fromisoformat(restart.split()[0].replace("Z", "+00:00"))

downtime = (restart_time - stop_time).total_seconds()

lag_text = (LOGS / "lag_monitor.log").read_text()

lags = []

for line in lag_text.splitlines():
    parts = line.split()
    if len(parts) >= 6 and parts[:2] == ["hw7-decision", "vacancies"]:
        if parts[5].isdigit():
            lags.append(int(parts[5]))

assert lags and lags[-1] == 0

metrics = {
    "total_processed": len(rows),
    "processed_before_stop": len(first),
    "processed_after_restart": len(second),
    "last_offset_before_stop": first[-1]["offset"],
    "first_offset_after_restart": second[0]["offset"],
    "last_offset": offsets[-1],
    "offset_sequence_correct": True,
    "artificial_delay_seconds": 1.5,
    "active_processing_seconds": round(active_seconds, 2),
    "mean_seconds_per_vacancy": round(active_seconds / len(rows), 3),
    "mean_vacancies_per_minute": round(len(rows) * 60 / active_seconds, 2),
    "rate_before_stop": first[-1]["rate"],
    "rate_after_restart": second[-1]["rate"],
    "downtime_seconds": downtime,
    "downtime_minutes": round(downtime / 60, 2),
    "lag_samples": len(lags),
    "maximum_observed_lag": max(lags),
    "lag_after_stop": 150 - len(first),
    "final_lag": lags[-1]
}

assert downtime >= 120

(BASE / "evidence" / "metrics.json").write_text(
    json.dumps(metrics, ensure_ascii=False, indent=2),
    encoding="utf-8"
)

print(json.dumps(metrics, ensure_ascii=False, indent=2))
print("\nMETRICS VALIDATION: PASSED")
