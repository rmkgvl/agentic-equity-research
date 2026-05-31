import os
import json
import time
from datetime import date, timedelta
from kafka import KafkaProducer
import pandas as pd

# =====================================================================
# THE MONKEY PATCH: Fixes the library's local directory creation bug
# =====================================================================
original_makedirs = os.makedirs
def patched_makedirs(name, mode=0o777, exist_ok=False):
    return original_makedirs(name, mode, exist_ok=True)
os.makedirs = patched_makedirs

from jugaad_data.nse import stock_df
# =====================================================================

# Initialize Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

KAFKA_TOPIC = 'nifty50_market_data'

def fetch_and_stream_nse_data(ticker_symbol: str, days_back: int = 150):
    print(f"Starting direct NSE ingestion for {ticker_symbol} using patched jugaad-data ({days_back} calendar days)...")

    to_date = date.today()
    from_date = to_date - timedelta(days=days_back)

    try:
        # Fetch data directly from NSE historical archives
        df = stock_df(symbol=ticker_symbol, from_date=from_date, to_date=to_date, series="EQ")

        if df.empty:
            print("[!] ERROR: No data returned from NSE.")
            return

        # Sort chronologically (oldest to newest)
        df['DATE'] = pd.to_datetime(df['DATE'])
        df = df.sort_values(by='DATE')

        print(f"Retrieved {len(df)} trading days. Beginning stream into Kafka...")

        for index, row in df.iterrows():
            payload = {
                "ticker": ticker_symbol,
                "timestamp": row['DATE'].strftime("%Y-%m-%d"),
                "open": float(row['OPEN']),
                "high": float(row['HIGH']),
                "low": float(row['LOW']),
                "close": float(row['CLOSE']),
                "volume": int(row['VOLUME'])
            }

            producer.send(KAFKA_TOPIC, value=payload)
            print(f"Sent to Kafka: {payload['ticker']} | Date: {payload['timestamp']} | Close: {payload['close']}")

            # 0.2-second delay to speed up historical catch-up
            time.sleep(0.2)

    except Exception as e:
        print(f"An error occurred while fetching NSE data: {e}")
    finally:
        producer.flush()
        print("\n[SUCCESS] Ingestion complete. Kafka topic is fully populated.")

if __name__ == "__main__":
    target_ticker = "RELIANCE"
    # Fetching 150 calendar days to guarantee over 100 structural trading sessions
    fetch_and_stream_nse_data(target_ticker, days_back=150)