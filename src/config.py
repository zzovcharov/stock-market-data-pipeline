import os

from dotenv import load_dotenv

load_dotenv()

SYMBOLS = os.getenv("SYMBOLS", "AAPL,MSFT").split(",")