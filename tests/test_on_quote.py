import asyncio
from types import SimpleNamespace
from src.ingest import on_quote

fake = SimpleNamespace(
    symbol="TEST",
    bid_price = 100.5,
    ask_price = 100.7,
    timestamp = "2026-12-06T07:00:00",
 )

asyncio.run(on_quote(fake))