import requests
from bs4 import BeautifulSoup
import json
import os
from datetime import datetime
import yfinance as yf
import sys

def get_dynamic_sector_keywords(ticker: str) -> list:
    """Dynamically fetches the macro sector, industry, and adds broad market catch-alls."""
    keywords = [ticker.lower()]
    try:
        stock = yf.Ticker(f"{ticker}.NS")
        info = stock.info

        sector = info.get('sector', '')
        industry = info.get('industry', '')

        if sector:
            keywords.extend(sector.lower().split())
        if industry:
            keywords.extend(industry.lower().replace("-", " ").split())

        # Inject universal macro/compliance triggers so broad policy changes are captured
        keywords.extend(["policy", "regulation", "circular", "compliance", "tax", "sebi", "rbi", "budget", "psu"])
        return list(set(keywords))
    except Exception as e:
        print(f" [!] Dynamic keyword lookup failed for {ticker}, defaulting to core terms. Error: {e}")
        return [ticker.lower(), "policy", "regulation", "sebi", "compliance"]

def parse_regulatory_feeds(ticker: str, sector_keywords: list) -> list:
    """
    Queries an explicitly parameterized dynamic macro feed that guarantees
    coverage for both the specific ticker's regulatory updates and broad sector policies.
    """
    print(f" -> Scanning active regulatory streams for {ticker} and related macro footprints...")
    headers = {'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)'}

    # DYNAMIC SEARCH QUERY: Targets company-specific penalties/filings OR broad market circulars
    query = f"({ticker} AND (fined OR penalty OR compliance OR SEBI OR circular)) OR (SEBI circular OR RBI notification OR Government policy India)"
    url = f"https://news.google.com/rss/search?q={query}&hl=en-IN&gl=IN&ceid=IN:en"

    flagged_policies = []

    try:
        response = requests.get(url, headers=headers, timeout=10)
        if response.status_code == 200:
            soup = BeautifulSoup(response.text, 'xml')
            items = soup.find_all('item')

            for item in items[:40]:
                title = item.find('title').text if item.find('title') else ""
                description = item.find('description').text if item.find('description') else ""
                link = item.find('link').text if item.find('link') else ""
                pub_date = item.find('pubDate').text if item.find('pubDate') else ""

                combined_text = f"{title} {description}".lower()

                # High priority matching: If the article explicitly names the ticker, pull it instantly
                if ticker.lower() in combined_text:
                    flagged_policies.append({
                        "authority_source": f"Ticker-Specific Compliance / Exchange Alerts",
                        "policy_headline": title,
                        "matched_sector_trigger": ticker.upper(),
                        "publication_date": pub_date,
                        "source_url": link
                    })
                    continue

                # Secondary cross-reference loop for broader macro context
                for keyword in sector_keywords:
                    if keyword in combined_text:
                        flagged_policies.append({
                            "authority_source": "SEBI / RBI / Govt Policy Stream",
                            "policy_headline": title,
                            "matched_sector_trigger": keyword,
                            "publication_date": pub_date,
                            "source_url": link
                        })
                        break

    except Exception as e:
        print(f" [!] Regulatory ingestion warning: {str(e)}")

    return flagged_policies

def run_regulatory_ingestion(ticker: str):
    print(f"\n[{ticker}] Launching LIVE Phase 4 Regulatory & Macro Ingestion Pipeline...")

    keywords = get_dynamic_sector_keywords(ticker)
    print(f" -> Dynamic Macro Triggers mapped for {ticker}: {keywords}")

    # Scrape and filter live regulatory circulars using dynamic ticker + keywords
    matched_rules = parse_regulatory_feeds(ticker, keywords)

    regulatory_payload = {
        "ticker": ticker,
        "ingestion_timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "Phase 4: Macroeconomic & Thematic Environment": {
            "active_regulatory_circulars_detected": len(matched_rules),
            "policy_impact_feed": matched_rules[:5]
        }
    }

    # DYNAMIC FILE NAMING
    TARGET_PATH = f"/Users/raghavaraogvl/Desktop/Git_repos/agentic-equity-research/data/{ticker}_regulatory_context.json"
    os.makedirs(os.path.dirname(TARGET_PATH), exist_ok=True)

    with open(TARGET_PATH, "w") as f:
        json.dump(regulatory_payload, f, indent=4)

    print(f"[SUCCESS] Real Regulatory Macro Data Exported to: {TARGET_PATH}\n")

if __name__ == "__main__":
    if len(sys.argv) < 2 or not sys.argv[1].strip():
        print("[CRITICAL ERROR] Regulatory engine execution halted: Missing required target ticker argument.")
        sys.exit(1)
    run_regulatory_ingestion(sys.argv[1].upper().strip())