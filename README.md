# FeatureVault

Register versioned features and reproduce event-time and availability-time joins in a local SQLite database.

## Install

Tested locally on Windows 11 and Python 3.12.9.

```sh
python -m pip install https://github.com/waybe123/FeatureVault/releases/download/v1.0.0/featurevault-1.0.0-py3-none-any.whl
featurevault --help
featurevault benchmark
```

## Example

```python
from featurevault import Store, Feature
db = Store()
db.register(Feature("load", transform="mean", window=60))
db.write("load", [("M1", 10, 12, 5.0)])
print(db.historical("load", [("M1",11), ("M1",12)]))
db.materialize("load", ["M1"], 12)
print(db.retrieve("load", ["M1"], 12))
db.close()
```

Use `featurevault init`, then `featurevault register --name load`. Import rows with `featurevault materialize --file data.csv --entities M1 --at 12`. Use retrieve, historical and validate with the same entities and timestamp. Inspect lists JSON schemas.

## Measured local performance

8,000 deterministic events, three-tick availability delay, 80 entities, 6,400 historical queries. No mismatches against analytical window means. The first 4,800 examples train a linear model on a controlled doubled-mean target. The remaining 1,600 yielded R² 1.0. This is a plumbing check.

| Retrieval | Median µs | p95 µs |
|---|---:|---:|
| Single | 15.25 | 16.74 |
| 80 entities | 422.55 | 504.24 |

50,116 historical lookups/s and 29,396 materialized entities/s. No mismatched online values. Two readers and one writer used separate connections. An invalid entity interrupted a transaction and the previous snapshot remained accessible. No distributed or crash-durability guarantees.

[API reference](docs/API.md) · [Runnable example](examples/demo.py) · [Benchmark report](results/report.json)

Run pytest and Ruff in a source checkout with development tools installed. MIT code. Dependencies retain their upstream licenses.

