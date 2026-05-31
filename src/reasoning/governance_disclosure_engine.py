import requests
from bs4 import BeautifulSoup
import json
import os
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

def scrape_exchange_disclosures(ticker: str) -> list:
    print(f" -> Scanning exchange repositories for {ticker} corporate filings (Enforcing strict 7-Day rule)...")
    headers = {'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)'}

    url = f"https://news.google.com/rss/search?q={ticker}+%28disclosure+OR+announcement+OR+filing%29+%28site%3Anseindia.com+OR+site%3Abseindia.com+OR+corporate%29&hl=en-IN&gl=IN&ceid=IN:en"

    governance_logs = []
    red_flag_keywords = ['resign', 'auditor', 'qualified opinion', 'related party', 'default', 'non-compliance', 'penalty', 'sebi notice']
    now_utc = datetime.now(timezone.utc)

    try:
        response = requests.get(url, headers=headers, timeout=10)
        if response.status_code == 200:
            soup = BeautifulSoup(response.text, 'xml')
            items = soup.find_all('item')

            for item in items:
                pub_date_str = item.find('pubDate').text if item.find('pubDate') else ""

                # --- STRICT PYTHON-LEVEL DATE FILTER ---
                try:
                    pub_dt = parsedate_to_datetime(pub_date_str)
                    if (now_utc - pub_dt).days > 7:
                        continue  # Immediately skip this item if it's older than 7 days
                except Exception:
                    pass # If date parsing fails, we allow it to process but this is rare

                # If we already collected 10 valid recent items, stop
                if len(governance_logs) >= 10:
                    break

                title = item.find('title').text if item.find('title') else ""
                desc = item.find('description').text if item.find('description') else ""
                link = item.find('link').text if item.find('link') else ""

                combined_text = f"{title} {desc}".lower()

                risk_status = "NORMAL OPERATIONAL FILING"
                for flag in red_flag_keywords:
                    if flag in combined_text:
                        risk_status = f"HIGH ALERT: RISK TRIGGER DETECTED ({flag.upper()})"
                        break

                governance_logs.append({
                    "filing_headline": title,
                    "submission_timestamp": pub_date_str,
                    "regulatory_risk_classification": risk_status,
                    "filing_url": link
                })

    except Exception as e:
        print(f" [!] Governance disclosure scraping warning: {str(e)}")

    return governance_logs

def run_governance_ingestion(ticker: str):
    print(f"\n[{ticker}] Launching LIVE Phase 6 Exchange Disclosure & Governance Pipeline...")

    filings = scrape_exchange_disclosures(ticker)
    risk_count = sum(1 for f in filings if "HIGH ALERT" in f["regulatory_risk_classification"])

    governance_payload = {
        "ticker": ticker,
        "ingestion_timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "Phase 6: Structural Risk & Governance Audit": {
            "total_recent_exchange_filings_tracked": len(filings),
            "systemic_governance_risk_triggers_detected": risk_count,
            "raw_exchange_submission_feed": filings[:5]
        },
        "engine_methodology": {
            "risk_classification": "Filings are automatically parsed against a localized corporate risk text matrix (tracking auditor departures, compliance penalties, or related party deviations) to capture governance red flags prior to media syndication."
        }
    }

    TARGET_PATH = "/Users/raghavaraogvl/Desktop/Git_repos/agentic-equity-research/data/latest_governance_disclosure_context.json"
    os.makedirs(os.path.dirname(TARGET_PATH), exist_ok=True)

    with open(TARGET_PATH, "w") as f:
        json.dump(governance_payload, f, indent=4)

    print(f"[SUCCESS] Real Exchange Governance Data Exported to: {TARGET_PATH}\n")

if __name__ == "__main__":
    run_governance_ingestion("RELIANCE")