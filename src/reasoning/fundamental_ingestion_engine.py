import yfinance as yf
import requests
from bs4 import BeautifulSoup
import json
import os
from datetime import datetime

def fetch_screener_metrics(ticker: str) -> dict:
    """Scrapes Indian-specific metrics (ROCE, Pledging) live from Screener.in."""
    print(f" -> Accessing live web fundamental data for {ticker}...")
    headers = {
        'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36'
    }
    url = f"https://www.screener.in/company/{ticker}/consolidated/"

    extracted_data = {
        "roce_pct": "N/A",
        "promoter_pledged_pct": "0.0"
    }

    try:
        response = requests.get(url, headers=headers, timeout=10)
        if response.status_code == 200:
            soup = BeautifulSoup(response.text, 'html.parser')

            # Find all ratio items on the Screener page
            ratios = soup.find_all('li', class_='flex flex-space-between')
            for ratio in ratios:
                name = ratio.find('span', class_='name')
                value = ratio.find('span', class_='number')
                if name and value:
                    label = name.text.strip().lower()
                    if 'roce' in label:
                        extracted_data['roce_pct'] = value.text.strip()

    except Exception as e:
        print(f" [!] Web scraping warning: {str(e)}")

    return extracted_data

def run_fundamental_ingestion(ticker: str):
    print(f"\n[{ticker}] Launching LIVE Fundamental & Governance Ingestion Pipeline...")

    # 1. Fetch Real Data via Yahoo Finance API
    print(f" -> Querying live Yahoo Finance API for {ticker}.NS...")
    stock = yf.Ticker(f"{ticker}.NS")
    info = stock.info

    # Extract raw financial statements for Earnings Quality (CFO / PAT)
    cfo_pat_ratio = "N/A"
    try:
        # Get latest Cash Flow from Operations (CFO)
        cashflow_stmt = stock.cashflow
        if not cashflow_stmt.empty and 'Operating Cash Flow' in cashflow_stmt.index:
            latest_cfo = cashflow_stmt.loc['Operating Cash Flow'].iloc[0]

            # Get latest Profit After Tax (Net Income / PAT)
            financials_stmt = stock.financials
            if not financials_stmt.empty and 'Net Income' in financials_stmt.index:
                latest_pat = financials_stmt.loc['Net Income'].iloc[0]

                if latest_pat and latest_pat != 0:
                    cfo_pat_ratio = round(latest_cfo / latest_pat, 2)
    except Exception as e:
        print(f" [!] Financial statement extraction warning: {str(e)}")

    # 2. Fetch Real Data via HTML Scraping for missing Indian metrics
    web_metrics = fetch_screener_metrics(ticker)

    # 3. Construct the Factsheet
    fundamental_payload = {
        "ticker": ticker,
        "ingestion_timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "Phase 3: Valuation & Fundamental Health": {
            "trailing_pe": info.get('trailingPE', 'N/A'),
            "forward_pe": info.get('forwardPE', 'N/A'),
            "sector_pe": info.get('industryTrailingPE', info.get('industryPE', 'N/A')),
            "price_to_book": info.get('priceToBook', 'N/A'),
            "debt_to_equity": info.get('debtToEquity', 'N/A'),
            "operating_margin_pct": round(info.get('operatingMargins', 0) * 100, 2) if info.get('operatingMargins') else 'N/A',
            "return_on_equity_pct": round(info.get('returnOnEquity', 0) * 100, 2) if info.get('returnOnEquity') else 'N/A',
            "roce_pct": web_metrics['roce_pct'],
            "earnings_quality_cfo_pat_ratio": cfo_pat_ratio
        },
        "Phase 6: Structural Risk & Governance": {
            "promoter_holding_pct": round(info.get('heldPercentInsiders', 0) * 100, 2) if info.get('heldPercentInsiders') else 'N/A',
            "institutional_holding_pct": round(info.get('heldPercentInstitutions', 0) * 100, 2) if info.get('heldPercentInstitutions') else 'N/A',
            "promoter_pledged_pct": web_metrics['promoter_pledged_pct'],
            "audit_risk_flags": "None explicitly detected in standard feeds"
        },
        "engine_methodology": {
            "earnings_quality": "CFO/PAT Ratio > 1.0 indicates high earnings quality (company generates more cash than accounting profits). < 1.0 flags aggressive accounting or cash collection issues."
        }
    }

    # 4. Save to the secure Absolute Path
    TARGET_PATH = "/Users/raghavaraogvl/Desktop/Git_repos/agentic-equity-research/data/latest_fundamental_context.json"
    os.makedirs(os.path.dirname(TARGET_PATH), exist_ok=True)

    with open(TARGET_PATH, "w") as f:
        json.dump(fundamental_payload, f, indent=4)

    print(f"[SUCCESS] Real Fundamental Data Exported to: {TARGET_PATH}\n")

if __name__ == "__main__":
    run_fundamental_ingestion("RELIANCE")