import pytest

from featurevault import Feature, Store


def test_future():
    s = Store()
    s.register(Feature("x", ttl=5))
    s.write("x", [("a", 1, 2, 4), ("a", 2, 5, 99), ("a", 8, 9, 3)])
    assert s.historical("x", [("a", 1), ("a", 3), ("a", 5)]) == [None, 4, 99]
    s.materialize("x", ["a"], 3)
    assert s.retrieve("x", ["a"], 6) == [(None, None)]
    with pytest.raises(KeyError):
        s.schema("x", 2)


def test_boundary():
    s = Store()
    s.register(Feature("x", transform="mean", window=2))
    s.write("x", [("a", 1, 1, 10), ("a", 2, 2, 2), ("a", 3, 3, 4)])
    assert s.historical("x", [("a", 3)]) == [3]
    s.materialize("x", ["a"], 3)
    with pytest.raises(ValueError):
        s.materialize("x", ["a", ""], 4)
    assert not s.skew("x", ["a"], 3)


def test_files(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    s = Store()
    s.register(Feature("x"))
    path = tmp_path / "test.parquet"
    pq.write_table(
        pa.table(dict(entity=["a"], event=[1], available=[2], value=[5])), path
    )
    s.ingest("x", path)
    assert s.historical("x", [("a", 2)]) == [5]
