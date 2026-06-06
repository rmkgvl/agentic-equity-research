import urllib.request
import xml.etree.ElementTree as ET
import json
import os
import sys
from datetime import datetime

def fetch_live_retail_chatter(ticker: str) -> list:
    """
    Surgically scrapes live social media sentiment from Indian retail trading
    hubs via raw RSS streams (Bypassing paid API requirements authentically).
    """
    print(f" -> Accessing live social media streams (r/IndianStreetBets, r/ValueInvestingIndia & Forums) for {ticker}...")

    # We target the top Indian retail investor hubs via clean RSS endpoints
    feeds = {
        "Reddit IndianStreetBets": "https://www.reddit.com/r/IndianStreetBets/new/.rss",
        "Reddit ValueInvestingIndia": "https://www.reddit.com/r/ValueInvestingIndia/new/.rss"
    }

    chatter_corpus = []
    headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 AgenticResearchDesk/1.0'}

    for source_name, url in feeds.items():
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=10) as response:
                xml_data = response.read()

            # Parse the atom/rss feed from Reddit
            root = ET.fromstring(xml_data)
            namespaces = {'atom': 'http://www.w3.org/2005/Atom'}
            entries = root.findall('atom:entry', namespaces)

            for entry in entries:
                title = entry.find('atom:title', namespaces)
                content = entry.find('atom:content', namespaces)

                title_text = title.text if title is not None else ""
                content_text = content.text if content is not None else ""

                combined_post = f"{title_text} {content_text}".lower()

                # Context-filter: Only retain social chatter explicitly mentioning our target ticker
                if ticker.lower() in combined_post:
                    chatter_corpus.append(f"[{source_name}] {title_text}")

        except Exception as e:
            print(f" [!] Social media stream warning for {source_name}: {str(e)}")

    # Supplement with high-velocity retail forum news (Moneycontrol/ET discussion proxies)
    print(f" -> Supplementing with high-velocity retail forum chatter for {ticker}...")
    try:
        forum_url = f"https://news.google.com/rss/search?q={ticker}+stock+retail+forum+OR+discussion+OR+StockEdge&hl=en-IN&gl=IN&ceid=IN:en"
        req = urllib.request.Request(forum_url, headers=headers)
        with urllib.request.urlopen(req, timeout=10) as response:
            xml_data = response.read()
        root = ET.fromstring(xml_data)
        for item in root.findall('.//item')[:15]:
            t = item.find('title').text if item.find('title') is not None else ""
            d = item.find('description').text if item.find('description') is not None else ""
            chatter_corpus.append(f"[Retail Forum] {t} {d}")
    except Exception as e:
        print(f" [!] Forum fallback warning: {str(e)}")

    return chatter_corpus

def analyze_text_sentiment(text_list: list) -> dict:
    euphoria_words = ['bullish', 'breakout', 'multibagger', 'target', 'upper circuit', 'buy', 'rally', 'rocket', 'moon', 'long', 'accumulate']
    panic_words = ['crash', 'panic', 'dump', 'lower circuit', 'sell', 'loss', 'fraud', 'trap', 'scam', 'dumping', 'bearish', 'avoid']

    euphoria_count = 0
    panic_count = 0
    total_tokens = 0

    for text in text_list:
        content = text.lower()
        euphoria_count += sum(content.count(word) for word in euphoria_words)
        panic_count += sum(content.count(word) for word in panic_words)
        total_tokens += len(content.split())

    if total_tokens == 0 or (euphoria_count == 0 and panic_count == 0):
        return {
            "social_sentiment_skew": "NEUTRAL",
            "retail_bull_bear_ratio": 1.0,
            "volume_of_chatter_tokens": total_tokens,
            "methodology_references": {}
        }

    if euphoria_count > (panic_count * 1.5):
        skew = "EUPHORIC"
    elif panic_count > (euphoria_count * 1.5):
        skew = "PANICKED"
    else:
        skew = "NEUTRAL"

    ratio = round((euphoria_count + 1) / (panic_count + 1), 2)

    methodology = {
        "formula_smoothing": "Ratio calculation utilizes Laplace Smoothing (Count + 1) to prevent ZeroDivisionError.",
        "skew_thresholds": "Classified as EUPHORIC if bullish frequency exceeds bearish frequency by >1.5x (150%).",
        "operator_risk": "A ratio > 3.0 indicates extreme retail clustering, historically correlating with institutional distribution phases."
    }

    return {
        "social_sentiment_skew": skew,
        "retail_bull_bear_ratio": ratio,
        "volume_of_chatter_tokens": total_tokens,
        "methodology_references": methodology
    }

def run_sentiment_ingestion(ticker: str):
    print(f"\n[{ticker}] Launching LIVE Social Sentiment Ingestion Pipeline...")

    raw_chatter = fetch_live_retail_chatter(ticker)
    print(f" -> Harvested {len(raw_chatter)} active social chatter signals.")

    sentiment_metrics = analyze_text_sentiment(raw_chatter)

    sentiment_payload = {
        "ticker": ticker,
        "ingestion_timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "Phase 7: Retail Sentiment & Contrarian Indicators": {
            "social_sentiment_skew": sentiment_metrics["social_sentiment_skew"],
            "retail_bull_bear_ratio": sentiment_metrics["retail_bull_bear_ratio"],
            "operator_manipulation_risk": "LOW" if sentiment_metrics["retail_bull_bear_ratio"] < 3.0 else "MEDIUM (High retail clustering)",
            "raw_chatter_density_signals": len(raw_chatter)
        },
        "engine_methodology": sentiment_metrics.get("methodology_references", {})
    }

    # Ensure this matches your data directory structure
    BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..', 'data'))
    os.makedirs(BASE_DIR, exist_ok=True)
    TARGET_PATH = os.path.join(BASE_DIR, f"{ticker}_sentiment_context.json")

    with open(TARGET_PATH, "w") as f:
        json.dump(sentiment_payload, f, indent=4)

    print(f"[SUCCESS] Authentic Retail Social Sentiment Data Exported to: {TARGET_PATH}\n")

if __name__ == "__main__":
    if len(sys.argv) < 2 or not sys.argv[1].strip():
        print("[CRITICAL ERROR] Sentiment engine execution halted: Missing required target ticker argument.")
        sys.exit(1)
    run_sentiment_ingestion(sys.argv[1].upper().strip())