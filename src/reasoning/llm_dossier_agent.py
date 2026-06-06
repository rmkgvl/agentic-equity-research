import json
import os

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..', 'data'))

def load_contracts(ticker: str):
    """Dynamically routes file payloads based on the requested ticker."""
    FILES = {
        "quantitative": f"{ticker}_quantitative_context.json",
        "fundamental": f"{ticker}_fundamental_context.json",
        "qualitative": f"{ticker}_qualitative_context.json",
        "sentiment": f"{ticker}_sentiment_context.json",
        "regulatory": f"{ticker}_regulatory_context.json",
        "flow": f"{ticker}_institutional_flow_context.json",
        "governance": f"{ticker}_governance_disclosure_context.json",
        "momentum": f"{ticker}_search_momentum_context.json",
        "derivatives": f"{ticker}_derivatives_context.json"
    }

    master_context = {}
    for key, filename in FILES.items():
        filepath = os.path.join(BASE_DIR, filename)
        if os.path.exists(filepath):
            with open(filepath, "r") as f:
                master_context[key] = json.load(f)
        else:
            print(f"[!] Warning: Missing context file - {filename}")
            master_context[key] = {"error": f"Data stream unavailable for {ticker}."}
    return master_context