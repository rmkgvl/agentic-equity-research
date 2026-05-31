import requests
from bs4 import BeautifulSoup
import json
import os
from datetime import datetime

def fetch_live_fii_dii_flows() -> dict:
    """
    Surgically extracts live daily Foreign & Domestic Institutional investor
    net trading activity in the Indian Cash Market (expressed in Crores INR).
    """
    print(" -> Pulling live FII/DII cash market trading activity data...")
    headers = {
        'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36'
    }

    # Targeting the primary public aggregator feed for institutional daily tracking
    url = "https://www.moneycontrol.com/stocks/marketstats/fii_dii_activity.php"

    flow_metrics = {
        "fii_net_investment_crores": 0.0,
        "dii_net_investment_crores": 0.0,
        "institutional_market_alignment": "MIXED FLOWS"
    }

    try:
        response = requests.get(url, headers=headers, timeout=10)
        if response.status_code == 200:
            soup = BeautifulSoup(response.text, 'html.parser')

            # Moneycontrol stores the latest session numbers in a data table.
            # We locate the table rows containing the daily net value data points.
            table = soup.find('table', class_='mctbl_top')
            if table:
                rows = table.find_all('tr')
                # Row 1 is usually the header, Row 2 is typically the latest date row
                if len(rows) > 1:
                    latest_row = rows[1]
                    cols = latest_row.find_all('td')

                    if len(cols) >= 5:
                        # Extract and clean string figures to floating variables
                        fii_net = cols[2].text.strip().replace(',', '')
                        dii_net = cols[4].text.strip().replace(',', '')

                        flow_metrics["fii_net_investment_crores"] = float(fii_net)
                        flow_metrics["dii_net_investment_crores"] = float(dii_net)

                        # Calculate structural directional alignment
                        if float(fii_net) > 0 and float(dii_net) > 0:
                            flow_metrics["institutional_market_alignment"] = "STRONGLY BULLISH (Coordinated Accumulation)"
                        elif float(fii_net) < 0 and float(dii_net) < 0:
                            flow_metrics["institutional_market_alignment"] = "STRONGLY BEARISH (Coordinated Liquidations)"
                        else:
                            flow_metrics["institutional_market_alignment"] = "MIXED FLOWS (Liquidity Rebalancing)"

    except Exception as e:
        print(f" [!] Institutional flow extraction warning: {str(e)}")

    return flow_metrics

def run_institutional_flow_ingestion(ticker: str):
    print(f"\n[{ticker}] Launching LIVE Phase 5 Institutional Capital Flow Pipeline...")

    # 1. Scrape the live institutional net movement figures
    flows = fetch_live_fii_dii_flows()

    # 2. Construct Phase 5 Data Contract
    flow_payload = {
        "ticker": ticker,
        "ingestion_timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "Phase 5: Institutional Capital Flow Catalyst": {
            "fii_net_investment_crores": flows["fii_net_investment_crores"],
            "dii_net_investment_crores": flows["dii_net_investment_crores"],
            "institutional_market_alignment": flows["institutional_market_alignment"]
        },
        "engine_methodology": {
            "institutional_alignment": "Coordinated Accumulation occurs when both FIIs (Foreign) and DIIs (Domestic) are simultaneously net buyers, maximizing probability of massive structural upward breakouts in large-caps."
        }
    }

    # 3. Save to absolute project data directory
    TARGET_PATH = "/Users/raghavaraogvl/Desktop/Git_repos/agentic-equity-research/data/latest_institutional_flow_context.json"
    os.makedirs(os.path.dirname(TARGET_PATH), exist_ok=True)

    with open(TARGET_PATH, "w") as f:
        json.dump(flow_payload, f, indent=4)

    print(f"[SUCCESS] Real Institutional Flow Data Exported to: {TARGET_PATH}\n")

if __name__ == "__main__":
    run_institutional_flow_ingestion("RELIANCE")