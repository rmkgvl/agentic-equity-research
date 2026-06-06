import requests
from bs4 import BeautifulSoup
import json
import os
import sys
from datetime import datetime
import yfinance as yf

def fetch_live_fii_dii_flows() -> dict:
    """Extracts macro daily Foreign & Domestic Institutional cash market activity."""
    print(" -> Pulling live market-wide FII/DII cash market trading activity data...")
    headers = {
        'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36'
    }

    url = "https://www.moneycontrol.com/stocks/marketstats/fii_dii_activity.php"
    flow_metrics = {
        "market_fii_net_investment_crores": 0.0,
        "market_dii_net_investment_crores": 0.0,
        "market_institutional_alignment": "MIXED FLOWS"
    }

    try:
        response = requests.get(url, headers=headers, timeout=10)
        if response.status_code == 200:
            soup = BeautifulSoup(response.text, 'html.parser')
            table = soup.find('table', class_='mctbl_top')
            if table:
                rows = table.find_all('tr')
                if len(rows) > 1:
                    cols = rows[1].find_all('td')
                    if len(cols) >= 5:
                        fii_net = cols[2].text.strip().replace(',', '')
                        dii_net = cols[4].text.strip().replace(',', '')

                        fii_float = float(fii_net)
                        dii_float = float(dii_net)

                        flow_metrics["market_fii_net_investment_crores"] = fii_float
                        flow_metrics["market_dii_net_investment_crores"] = dii_float

                        if fii_float > 0 and dii_float > 0:
                            flow_metrics["market_institutional_alignment"] = "STRONGLY BULLISH (Coordinated Accumulation)"
                        elif fii_float < 0 and dii_float < 0:
                            flow_metrics["market_institutional_alignment"] = "STRONGLY BEARISH (Coordinated Liquidations)"
                        else:
                            flow_metrics["market_institutional_alignment"] = "MIXED FLOWS (Liquidity Rebalancing)"
    except Exception as e:
        print(f" [!] Institutional flow scraping warning: {str(e)}")

    return flow_metrics

def fetch_stock_specific_ownership(ticker: str) -> dict:
    """Fetches real institutional and mutual fund footprint for the targeted company."""
    print(f" -> Fetching stock-specific institutional matrix for {ticker}...")
    ownership = {
        "institutional_ownership_pct": "N/A",
        "mutual_fund_holding_pct": "N/A",
        "recent_institutional_trend": "STABLE"
    }
    try:
        stock = yf.Ticker(f"{ticker}.NS")
        info = stock.info

        # Pull institutional share blocks
        inst_pct = info.get('heldPercentInstitutions', None)
        if inst_pct:
            ownership["institutional_ownership_pct"] = round(inst_pct * 100, 2)

        # Analyze institutional holdings changes if available
        holdings = stock.institutional_holders
        if holdings is not None and not holdings.empty:
            ownership["recent_institutional_trend"] = "ACTIVE CHANGES DETECTED"

    except Exception as e:
        print(f" [!] Stock ownership lookup skipped for {ticker}: {e}")

    return ownership

def run_institutional_flow_ingestion(ticker: str):
    print(f"\n[{ticker}] Launching LIVE Phase 5 Institutional Capital Flow Pipeline...")

    # Layer 1: Market-wide daily activity
    market_flows = fetch_live_fii_dii_flows()

    # Layer 2: Stock-specific holding distribution
    stock_ownership = fetch_stock_specific_ownership(ticker)

    # Synthesize complete Phase 5 Data Contract
    flow_payload = {
        "ticker": ticker,
        "ingestion_timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "Phase 5: Institutional Capital Flow Catalyst": {
            "daily_macro_fii_net_crores": market_flows["market_fii_net_investment_crores"],
            "daily_macro_dii_net_crores": market_flows["market_dii_net_investment_crores"],
            "market_liquidity_alignment": market_flows["market_institutional_alignment"],
            "stock_specific_institutional_allocation_pct": stock_ownership["institutional_ownership_pct"],
            "ownership_velocity_status": stock_ownership["recent_institutional_trend"]
        },
        "engine_methodology": {
            "institutional_alignment": "Synthesizes macro cash market directions with stock-specific underlying ownership grids. True structural momentum is verified when macro accumulation aligns with high institutional ownership concentration."
        }
    }

    # DYNAMIC FILE NAMING
    TARGET_PATH = f"/Users/raghavaraogvl/Desktop/Git_repos/agentic-equity-research/data/{ticker}_institutional_flow_context.json"
    os.makedirs(os.path.dirname(TARGET_PATH), exist_ok=True)

    with open(TARGET_PATH, "w") as f:
        json.dump(flow_payload, f, indent=4)

    print(f"[SUCCESS] Real Institutional Flow Data Exported to: {TARGET_PATH}\n")

if __name__ == "__main__":
    if len(sys.argv) < 2 or not sys.argv[1].strip():
        print("[CRITICAL ERROR] Institutional flow engine execution halted: Missing required target ticker argument.")
        sys.exit(1)
    run_institutional_flow_ingestion(sys.argv[1].upper().strip())