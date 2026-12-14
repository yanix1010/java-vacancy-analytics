import json
from pathlib import Path
from datetime import datetime, timezone

from jsonschema import Draft202012Validator, FormatChecker

BASE = Path(__file__).resolve().parent

BOOTSTRAP_SERVERS = "localhost:19092"
VACANCIES_TOPIC = "vacancies"
ANSWERS_TOPIC = "answers"

DECISION_GROUP = "hw7-decision"
SINK_GROUP = "hw7-sink"

BATCH_SIZE = 150
DELAY_SECONDS = 1.5
MODEL_NAME = "regex-pymorphy3-v1"

def now():
    return datetime.now(timezone.utc).isoformat()

def encode(data):
    return json.dumps(data, ensure_ascii=False).encode("utf-8")

def decode(data):
    return json.loads(data.decode("utf-8"))

def validate(data, schema_name):
    path = BASE / "schemas" / f"{schema_name}.json"
    schema = json.loads(path.read_text(encoding="utf-8"))

    Draft202012Validator(
        schema,
        format_checker=FormatChecker()
    ).validate(data)
