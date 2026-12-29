import asyncio
import json
from types import SimpleNamespace

from src import ingest


def test_on_quote_writes_record(tmp_path, monkeypatch):
    monkeypatch.setattr(ingest, "raw_dir", tmp_path)
    fake = SimpleNamespace(
        symbol="TEST",
        bid_price=100.5,
        ask_price=100.7,
        timestamp="2026-12-06T07:00:00",
    )

    asyncio.run(ingest.on_quote(fake))

    files = list(tmp_path.glob("quotes_*.jsonl"))
    assert len(files) == 1
    record = json.loads(files[0].read_text().splitlines()[0])
    assert record["symbol"] == "TEST"
    assert record["bid_price"] == 100.5
    assert record["ask_price"] == 100.7