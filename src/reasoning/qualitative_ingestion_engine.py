import urllib.request
import xml.etree.ElementTree as ET
import json
import os
import time
from datetime import datetime

def clean_html_tags(text: str) -> str:
    """Removes basic HTML artifacts from feed descriptions."""
    if not text:
        return ""
    import re
    clean = re.compile('<.*?>')
    return re.sub(clean, '', text).strip()

def route_to_phase(title: str, description: str) -> str:
    """Categorizes news items into specific dossier phases using standard keyword matrices."""
    content = f"{title} {description}".lower()

    # Keyword matrices for Indian markets
    macro_keywords = ['rbi', 'sebi', 'inflation', 'pli', 'subsidy', 'monetary', 'interest rate', 'crude', 'dollar', 'rupee', 'sectoral', 'policy']
    catalyst_keywords = ['q1', 'q2', 'q3', 'q4', 'earnings', 'revenue', 'ebitda', 'profit', 'dividend', 'order win', 'acquisition', 'expansion', 'guidance', 'fii', 'dii', 'shareholding']
    governance_keywords = ['promoter', 'pledge', 'auditor', 'resigned', 'legal', 'court', 'tax dispute', 'related party', 'rpt', 'insider', 'sebi notice', 'penalty']

    if any(k in content for k in governance_keywords):
        return "Phase 6: Structural Risk & Governance"
    elif any(k in content for k in macro_keywords):
        return "Phase 4: Macroeconomic & Thematic Environment"
    elif any(k in content for k in catalyst_keywords):
        return "Phase 5: Catalysts & Forward Visibility"
    else:
        return "General Market Narrative"

def run_qualitative_ingestion(ticker: str, limit_per_source: int = 5):
    print(f"\n[{ticker}] Launching Qualitative Ingestion Pipeline...")

    # Multi-source feeds mapped to Indian tickers (.NS for Yahoo, NSE: for Google)
    feeds = {
        "Yahoo Finance": f"https://feeds.finance.yahoo.com/rss/2.0/headline?s={ticker}.NS&region=IN&lang=en-IN",
        "Google News RSS": f"https://news.google.com/rss/search?q={ticker}+NSE+India&hl=en-IN&gl=IN&ceid=IN:en"
    }

    seen_headlines = set()
    ingested_payload = {
        "ticker": ticker,
        "ingestion_timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "Phase 4: Macroeconomic & Thematic Environment": [],
        "Phase 5: Catalysts & Forward Visibility": [],
        "Phase 6: Structural Risk & Governance": [],
        "General Market Narrative": []
    }

    for source_name, url in feeds.items():
        try:
            print(f" -> Polling feed from {source_name}...")
            req = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0'})
            with urllib.request.urlopen(req, timeout=10) as response:
                content = response.read()

            root = ET.fromstring(content)
            items = root.findall('.//item')[:limit_per_source]

            for item in items:
                title = item.find('title').text if item.find('title') is not None else ""
                desc = item.find('description').text if item.find('description') is not None else ""
                pub_date = item.find('pubDate').text if item.find('pubDate') is not None else ""

                # Deduplication logic (checks for close variations or exact matches)
                simplified_headline = title.split(" - ")[0].strip().lower()
                if simplified_headline in seen_headlines:
                    continue
                seen_headlines.add(simplified_headline)

                cleaned_desc = clean_html_tags(desc)
                phase_bucket = route_to_phase(title, cleaned_desc)

                news_object = {
                    "headline": title,
                    "summary": cleaned_desc if cleaned_desc else "No abstract provided.",
                    "published": pub_date,
                    "source": source_name
                }

                ingested_payload[phase_bucket].append(news_object)

        except Exception as e:
            print(f" [!] Ingestion warning for {source_name}: {str(e)}")

    # --- FIXED EXPLICIT PATHING MATRIX ---
    TARGET_PATH = "/Users/raghavaraogvl/Desktop/Git_repos/agentic-equity-research/data/latest_qualitative_context.json"

    # Ensure the target directory physically exists inside the repo
    os.makedirs(os.path.dirname(TARGET_PATH), exist_ok=True)

    with open(TARGET_PATH, "w") as f:
        json.dump(ingested_payload, f, indent=4)

    print(f"[SUCCESS] Qualitative Ingestion Document generated at: {TARGET_PATH}\n")

if __name__ == "__main__":
    run_qualitative_ingestion("RELIANCE")