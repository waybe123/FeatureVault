import argparse
import json
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
import psutil
from sklearn.linear_model import LinearRegression

from . import Feature, Store


def benchmark():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "events.db"
        s = Store(path)
        s.register(Feature("load", transform="mean", window=10))
        keys = [str(i) for i in range(80)]
        s.write(
            "load", ((k, t, t + 3, float(t + int(k))) for k in keys for t in range(100))
        )
        queries = [(k, t) for t in range(20, 100) for k in keys]
        start = time.perf_counter()
        x = s.historical("load", queries)
        joins = len(x) / (time.perf_counter() - start)
        expected = [t - 6 + int(k) for k, t in queries]
        model = LinearRegression().fit(
            np.array(x[:4800])[:, None], np.array(expected[:4800]) * 2
        )
        r2 = model.score(np.array(x[4800:])[:, None], np.array(expected[4800:]) * 2)
        start = time.perf_counter()
        s.materialize("load", keys, 99)
        throughput = len(keys) / (time.perf_counter() - start)
        latency = {}
        for n in [1, 80]:
            values = []
            for _ in range(100):
                start = time.perf_counter_ns()
                s.retrieve("load", keys[:n], 99)
                values.append((time.perf_counter_ns() - start) / 1000)
            latency[n] = np.percentile(values, [50, 95]).tolist()

        def worker(writer):
            db = Store(path)
            for _ in range(12):
                if writer:
                    db.materialize("load", keys, 99)
                else:
                    assert len(db.retrieve("load", keys, 99)) == 80
            db.close()

        with ThreadPoolExecutor(3) as pool:
            list(pool.map(worker, [True, False, False]))
        try:
            s.materialize("load", ["0", ""], 105)
        except ValueError:
            pass
        recovered = s.retrieve("load", ["0"], 99)[0][0] == 93
        results = dict(
            leaks=int(np.count_nonzero(np.array(x) != expected)),
            test_r2=r2,
            joins_per_sec=joins,
            materializations_per_sec=throughput,
            latency_us=latency,
            skew=len(s.skew("load", keys, 99)),
            recovered=recovered,
            freshness=s.retrieve("load", ["0"], 99)[0][1],
            missing=float(
                np.mean(
                    [v is None for v, _ in s.retrieve("load", keys + ["absent"], 99)]
                )
            ),
            peak_ram=getattr(psutil.Process().memory_info(), "peak_wset", None),
        )
        s.close()
        results["bytes"] = path.stat().st_size
    return results


def main():
    p = argparse.ArgumentParser()
    p.add_argument(
        "action",
        choices="init register materialize retrieve historical validate inspect benchmark".split(),
    )
    p.add_argument("--db", default="features.db")
    p.add_argument("--name", default="load")
    p.add_argument("--version", type=int, default=1)
    p.add_argument("--at", type=int, default=0)
    p.add_argument("--entities", nargs="+", default=["asset"])
    p.add_argument("--schema")
    p.add_argument("--file")
    a = p.parse_args()
    if a.action == "benchmark":
        Path("results").mkdir(exist_ok=True)
        Path("results/report.json").write_text(json.dumps(benchmark(), indent=2))
        return
    s = Store(a.db)
    n, v, k, t = a.name, a.version, a.entities, a.at
    if a.action == "register":
        s.register(Feature(**json.loads(a.schema)) if a.schema else Feature(n, v))
    if a.file:
        s.ingest(n, a.file, v)
    if a.action == "materialize":
        s.materialize(n, k, t, v)
    if a.action == "retrieve":
        print(s.retrieve(n, k, t, v))
    if a.action == "historical":
        print(s.historical(n, [(i, t) for i in k], v))
    if a.action == "validate":
        print(s.skew(n, k, t, v))
    if a.action == "inspect":
        print(s.db.execute("SELECT schema FROM registry").fetchall())
    s.close()


if __name__ == "__main__":
    main()
