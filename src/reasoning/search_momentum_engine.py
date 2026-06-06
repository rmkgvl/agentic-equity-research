import requests
from bs4 import BeautifulSoup
import json
import os
import sys
from datetime import datetime

def assess_search_momentum(ticker: str) -> dict:
    print(f" -> Querying web traffic indices for {ticker} search interest...")
    headers = {'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)'}
    url = f"https://news.google.com/rss/search?q={ticker}+stock+breakout+OR+rally+OR+share+price&hl=en-IN&gl=IN&ceid=IN:en"
    velocity_score = 50
    captured_trends = []

    try:
        response = requests.get(url, headers=headers, timeout=10)
        if response.status_code == 200:
            soup = BeautifulSoup(response.text, 'xml')
            items = soup.find_all('item')
            item_count = len(items)
            if item_count > 25:
                velocity_score = 85
                momentum_status = "ACCELERATING (High Retail Crowding)"
            elif item_count > 10:
                velocity_score = 65
                momentum_status = "STABLE (Normal Public Interest)"
            else:
                velocity_score = 30
                momentum_status = "DECELERATING (Institutional Dominance)"

            for item in items[:5]:
                captured_trends.append({
                    "trend_headline": item.find('title').text if item.find('title') else "",
                    "timestamp": item.find('pubDate').text if item.find('pubDate') else ""
                })
    except Exception as e:
        print(f" [!] Search momentum indexing warning: {str(e)}")
        momentum_status = "UNKNOWN (Data stream disconnect)"

    return {
        "search_velocity_index_score": velocity_score,
        "search_momentum_status": momentum_status,
        "recent_breakout_queries": captured_trends
    }

def run_search_momentum_ingestion(ticker: str):
    print(f"\n[{ticker}] Launching LIVE Phase 7 Search Trend Ingestion Pipeline...")
    trend_metrics = assess_search_momentum(ticker)
    trend_payload = {
        "ticker": ticker,
        "ingestion_timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "Phase 7: Search Trend Momentum": {
            "search_velocity_index_score_0_100": trend_metrics["search_velocity_index_score"],
            "search_momentum_status": trend_metrics["search_momentum_status"],
            "monitored_retail_query_footprints": trend_metrics["recent_breakout_queries"]
        },
        "engine_methodology": {
            "search_momentum": "A search velocity score > 80 indicates retail search interest is entering a parabolic expansion phase."
        }
    }

    # DYNAMIC FILE NAMING
    TARGET_PATH = f"/Users/raghavaraogvl/Desktop/Git_repos/agentic-equity-research/data/{ticker}_search_momentum_context.json"
    os.makedirs(os.path.dirname(TARGET_PATH), exist_ok=True)
    with open(TARGET_PATH, "w") as f:
        json.dump(trend_payload, f, indent=4)
    print(f"[SUCCESS] Real Search Trend Data Exported to: {TARGET_PATH}\n")

if __name__ == "__main__":
    if len(sys.argv) < 2 or not sys.argv[1].strip():
        print("[CRITICAL ERROR] Search Momentum engine execution halted: Missing required target ticker argument.")
        sys.exit(1)
    run_search_momentum_ingestion(sys.argv[1].upper().strip())