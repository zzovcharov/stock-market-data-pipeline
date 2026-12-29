from pathlib import Path

import duckdb
import pandas as pd
from arcticdb import Arctic

root = Path(__file__).resolve().parent.parent

con = duckdb.connect(str(root / "data" / "warehouse.duckdb"), read_only=True)
bars = con.execute("SELECT * FROM bars ORDER BY symbol, timestamp").df()
con.close()

ac = Arctic(f"lmdb://{(root / 'data' / 'arctic').as_posix()}")
lib = ac.get_library("bars", create_if_missing=True)

aapl = bars[bars["symbol"] == "AAPL"].set_index("timestamp")
aapl.index = pd.to_datetime(aapl.index, utc=True)
lib.write("AAPL", aapl)

back = lib.read("AAPL").data
print("rows written and read back:", len(back))

fixed = aapl.copy()
fixed["close"] = fixed["close"] * 1.01
lib.write("AAPL", fixed)

print("versions stored:", len(lib.list_versions("AAPL")))
old = lib.read("AAPL", as_of=0).data
new = lib.read("AAPL").data
print("first close, version 0:", old["close"].iloc[0])
print("first close, latest:", new["close"].iloc[0])