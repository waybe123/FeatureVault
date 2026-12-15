# SDK
Feature metadata includes name, version, entity, group, owner, description, dtype, default, TTL and transform. Register a new version for every schema change. Pass version as v to Store operations. Inputs are nonempty string keys and integer timestamps in consistent units. CSV and Parquet columns are entity,event,available,value.

write and ingest allow historical backfills. For each event time the latest available revision wins. Window boundaries are (at − min(window,ttl), at]. Available must be at most at. Supported transformations are latest, scale, category (fixed vocabulary), mean, min, max, sum and count. Use numeric inputs for aggregates.

materialize atomically updates selected entities and rejects older snapshots by leaving the newer row unchanged. retrieve returns (value,age) or (default,None). strict=True raises for missing or expired data. Online values are snapshots. Rematerialize sliding windows before serving at a new cutoff. skew compares both paths. retain permanently removes events before a cutoff and invalidates online rows. One SQLite connection per thread.
