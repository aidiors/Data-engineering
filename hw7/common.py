import json
import os
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
from confluent_kafka import Consumer, Producer
from jsonschema import Draft202012Validator, FormatChecker
from pyiceberg.catalog import load_catalog
from pyiceberg.io.pyarrow import PyArrowFileIO

ROOT = Path(__file__).resolve().parent
ART = ROOT / "artifacts"
LAKE = Path(os.environ.get("HW7_LAKE", ROOT.parent / "hw6/lake")).resolve()
BROKER = os.environ.get("HW7_BROKER", "localhost:19092")
BACKEND = os.environ.get("HW7_BACKEND", "http://127.0.0.1:18087")
MODEL = "ai-forever/FRIDA-Decisions"
TABLE = "streaming.answers"
DECISION_GROUP = "hw7-decision"
SINK_GROUP = "hw7-sink"
ANSWER_SCHEMA = pa.schema(
    [("vacancy_id", pa.int64())]
    + [(key, pa.string()) for key in ("grade", "work_format", "model", "answered_at")]
)
VALIDATORS = {
    name: Draft202012Validator(
        json.loads((ROOT / "schemas" / f"{name}.json").read_text(encoding="utf-8")),
        format_checker=FormatChecker(),
    )
    for name in ("vacancies", "answers")
}


class LocalFileIO(PyArrowFileIO):
    @staticmethod
    def parse_location(location, properties=None):
        scheme, netloc, path = PyArrowFileIO.parse_location(location, properties or {})
        if (
            os.name == "nt"
            and scheme == "file"
            and len(path) > 3
            and path[0] == "/"
            and path[2] == ":"
        ):
            path = path[1:]
        return scheme, netloc, path


def now():
    return datetime.now(UTC).isoformat()


def dump(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(obj, ensure_ascii=False, indent=2, default=str) + "\n",
        encoding="utf-8",
        newline="\n",
    )


def read(name):
    return json.loads((ART / name).read_text(encoding="utf-8"))


def event(name, **fields):
    print(json.dumps({"at": now(), "event": name, **fields}, ensure_ascii=False), flush=True)


def catalog():
    if not (LAKE / "catalog.db").exists():
        raise FileNotFoundError(f"HW6 catalog missing: {LAKE}")
    return load_catalog(
        "local",
        type="sql",
        uri=f"sqlite:///{(LAKE / 'catalog.db').as_posix()}",
        warehouse=(LAKE / "warehouse").as_uri(),
        **{"py-io-impl": "common.LocalFileIO"},
    )


def producer(transactional=False):
    config = {"bootstrap.servers": BROKER, "enable.idempotence": True, "acks": "all"}
    if transactional:
        config["transactional.id"] = "hw7-decision-worker"
    return Producer(config)


def consumer(group, topic):
    client = Consumer(
        {
            "bootstrap.servers": BROKER,
            "group.id": group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "isolation.level": "read_committed",
            "max.poll.interval.ms": 900000,
        }
    )
    client.subscribe([topic])
    return client


def encode(topic, value):
    VALIDATORS[topic].validate(value)
    return json.dumps(value, ensure_ascii=False).encode("utf-8")


def decode(topic, message):
    if message.error():
        raise RuntimeError(message.error())
    value = json.loads(message.value())
    VALIDATORS[topic].validate(value)
    return value
