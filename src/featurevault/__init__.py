"""Local versioned features with event-time and availability-time cutoffs."""

import csv
import json
import math
import sqlite3
from dataclasses import asdict, dataclass
from pathlib import Path


@dataclass(frozen=True)
class Feature:
    name: str
    version: int = 1
    entity: str = "asset"
    group: str = "default"
    owner: str = "local"
    description: str = ""
    dtype: str = "float"
    transform: str = "latest"
    window: int = 3600
    ttl: int = 3600
    default: float | None = None
    factor: float = 1.0
    categories: tuple = ()

    def __post_init__(self):
        if (
            self.transform
            not in ("latest", "count", "mean", "sum", "min", "max", "scale", "category")
            or self.dtype not in ("int", "float", "str")
            or min(self.version, self.window, self.ttl) < 1
            or not self.name
        ):
            raise ValueError("Invalid schema")


class Store:
    def __init__(self, path=":memory:"):
        self.db = sqlite3.connect(path, timeout=10)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript("""
  CREATE TABLE IF NOT EXISTS registry(name TEXT,v INTEGER,schema TEXT NOT NULL,PRIMARY KEY(name,v));
  CREATE TABLE IF NOT EXISTS events(name TEXT,v INTEGER,id TEXT,t INTEGER,a INTEGER,value TEXT NOT NULL,PRIMARY KEY(name,v,id,t,a),CHECK(a>=t));
  CREATE TABLE IF NOT EXISTS online(name TEXT,v INTEGER,id TEXT,snapshot INTEGER,last INTEGER,value TEXT,PRIMARY KEY(name,v,id));
  """)

    def close(self):
        self.db.close()

    def register(self, s: Feature):
        with self.db:
            self.db.execute(
                "INSERT INTO registry VALUES(?,?,?)",
                (s.name, s.version, json.dumps(asdict(s))),
            )

    def schema(self, name, v=1):
        row = self.db.execute(
            "SELECT schema FROM registry WHERE name=? AND v=?", (name, v)
        ).fetchone()
        if not row:
            raise KeyError((name, v))
        return Feature(**json.loads(row[0]))

    def write(self, name, rows, v=1):
        s = self.schema(name, v)
        with self.db:
            for entity, t, a, value in rows:
                if (
                    not isinstance(entity, str)
                    or not entity.strip()
                    or not isinstance(t, int)
                    or not isinstance(a, int)
                    or a < t
                    or value is None
                ):
                    raise ValueError("Invalid entity, timestamp or value")
                val = {"int": int, "float": float, "str": str}[s.dtype](value)
                if s.dtype != "str" and not math.isfinite(val):
                    raise ValueError()
                if s.transform == "category" and val not in s.categories:
                    raise ValueError("Unknown category")
                self.db.execute(
                    "INSERT INTO events VALUES(?,?,?,?,?,?)",
                    (name, v, entity, t, a, json.dumps(val)),
                )

    def ingest(self, name, path, v=1):
        if Path(path).suffix == ".parquet":
            import pyarrow.parquet as pq

            rows = (
                r
                for batch in pq.ParquetFile(path).iter_batches(batch_size=2048)
                for r in batch.to_pylist()
            )
            self.write(name, convert(rows), v)
        else:
            with open(path, encoding="utf8") as f:
                self.write(name, convert(csv.DictReader(f)), v)

    def _at(self, s, entity, at):
        horizon = (
            min(s.ttl, s.window)
            if s.transform in ("count", "sum", "mean", "min", "max")
            else s.ttl
        )
        rows = self.db.execute(
            "SELECT t,value FROM events WHERE name=? AND v=? AND id=? AND t>? AND t<=? AND a<=? ORDER BY t DESC,a DESC",
            (s.name, s.version, entity, at - horizon, at, at),
        )
        values = {}
        for t, val in rows:
            values.setdefault(t, json.loads(val))
            if s.transform in ("latest", "scale", "category"):
                break
        if not values:
            return None, s.default
        x = list(values.values())
        return next(iter(values)), {
            "latest": lambda: x[0],
            "scale": lambda: x[0] * s.factor,
            "category": lambda: s.categories.index(x[0]),
            "sum": lambda: sum(x),
            "mean": lambda: sum(x) / len(x),
            "min": lambda: min(x),
            "max": lambda: max(x),
            "count": lambda: len(x),
        }[s.transform]()

    def historical(self, name, requests, v=1):
        s = self.schema(name, v)
        return [self._at(s, k, t)[1] for k, t in requests]

    def materialize(self, name, entities, at, v=1):
        s = self.schema(name, v)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            for entity in entities:
                if not entity:
                    raise ValueError("Empty entity")
                last, value = self._at(s, entity, at)
                self.db.execute(
                    "INSERT INTO online VALUES(?,?,?,?,?,?) ON CONFLICT(name,v,id) DO UPDATE SET snapshot=excluded.snapshot,last=excluded.last,value=excluded.value WHERE excluded.snapshot>=online.snapshot",
                    (name, v, entity, at, last, json.dumps(value)),
                )

    def retrieve(self, name, entities, now, v=1, strict=False):
        s = self.schema(name, v)
        out = []
        for k in entities:
            row = self.db.execute(
                "SELECT snapshot,last,value FROM online WHERE name=? AND v=? AND id=?",
                (name, v, k),
            ).fetchone()
            if not row or row[0] > now or row[1] is None or now - row[1] >= s.ttl:
                if strict:
                    raise KeyError(k)
                out.append((s.default, None))
            else:
                out.append((json.loads(row[2]), now - row[1]))
        return out

    def skew(self, name, entities, at, v=1):
        return [
            k
            for k, x, (y, _) in zip(
                entities,
                self.historical(name, [(k, at) for k in entities], v),
                self.retrieve(name, entities, at, v),
                strict=True,
            )
            if x != y
        ]

    def retain(self, name, before, v=1):
        with self.db:
            self.db.execute(
                "DELETE FROM events WHERE name=? AND v=? AND t<?", (name, v, before)
            )
            self.db.execute("DELETE FROM online WHERE name=? AND v=?", (name, v))


def convert(rows):
    for r in rows:
        yield r["entity"], int(r["event"]), int(r["available"]), r["value"]
