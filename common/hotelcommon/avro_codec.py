import io
import json
import os
from pathlib import Path

from fastavro import parse_schema, schemaless_reader, schemaless_writer

SCHEMA_DIR = Path(os.getenv("SCHEMA_DIR", Path(__file__).resolve().parents[2] / "schemas"))


def load_schema(name):
    with open(SCHEMA_DIR / name, encoding="utf-8") as f:
        return parse_schema(json.load(f))


RESERVATION_SCHEMA = load_schema("reservation_event.avsc")
PAYMENT_SCHEMA = load_schema("payment_event.avsc")


def encode(record, schema):
    buf = io.BytesIO()
    schemaless_writer(buf, schema, record)
    return buf.getvalue()


def decode(data, schema):
    return schemaless_reader(io.BytesIO(data), schema)
