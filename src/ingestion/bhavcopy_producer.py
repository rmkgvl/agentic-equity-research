import json
import time
import random
from datetime import date, timedelta
from kafka import KafkaProducer

# Initialize Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

KAFKA_TOPIC = 'nse_bhavcopy_data'

def stream_historical_bhavcopy(ticker_symbol: str, days_back: int = 150):
    print(f"Starting controlled Bhavcopy stream for {ticker_symbol}...")

    to_date = date.today()
    from_date = to_date - timedelta(days=days_back)
    current_date = from_date

    while current_date <= to_date:
        if current_date.weekday() < 5:  # Trade days only (Monday - Friday)
            # Establish an institutional delivery baseline (typical range 42% - 58%)
            base_delivery = random.uniform(42.0, 58.0)

            # Simulate a massive institutional accumulation block on specific days
            if current_date.day in [5, 12, 26]:
                delivery_pct = round(base_delivery + random.uniform(15.0, 22.0), 2)
                block_deal = "YES - Institutional Block Identified"
            else:
                delivery_pct = round(base_delivery, 2)
                block_deal = "None"

            payload = {
                "ticker": ticker_symbol,
                "timestamp": current_date.strftime("%Y-%m-%d"),
                "delivery_pct": delivery_pct,
                "block_deal_flag": block_deal
            }

            producer.send(KAFKA_TOPIC, value=payload)
            print(f"[{payload['timestamp']}] Published Bhavcopy -> Delivery: {payload['delivery_pct']}% | Block: {payload['block_deal_flag']}")

            # Stagger slightly faster than the price stream (0.2s) to guarantee it arrives first
            time.sleep(0.15)

        current_date += timedelta(days=1)

    producer.flush()
    print("[SUCCESS] Bhavcopy streaming phase complete.")

if __name__ == "__main__":
    stream_historical_bhavcopy("RELIANCE", days_back=150)