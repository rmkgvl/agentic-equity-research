import json
import os
from datetime import datetime

BASE_DIR = "/Users/raghavaraogvl/Desktop/Git_repos/agentic-equity-research/data/"

FILES = {
    "quantitative": "latest_quantitative_context.json",
    "fundamental": "latest_fundamental_context.json",
    "qualitative": "latest_qualitative_context.json",
    "sentiment": "latest_sentiment_context.json",
    "regulatory": "latest_regulatory_context.json",
    "flow": "latest_institutional_flow_context.json",
    "governance": "latest_governance_disclosure_context.json",
    "momentum": "latest_search_momentum_context.json",
    "derivatives": "latest_derivatives_context.json"
}

def load_contracts():
    master_context = {}
    for key, filename in FILES.items():
        filepath = os.path.join(BASE_DIR, filename)
        if os.path.exists(filepath):
            with open(filepath, "r") as f:
                master_context[key] = json.load(f)
        else:
            print(f"[!] Warning: Missing context file - {filename}")
            master_context[key] = {"error": "Data stream unavailable for this phase."}
    return master_context

def build_llm_prompt(context: dict) -> str:
    ticker = context.get('quantitative', {}).get('ticker', 'UNKNOWN ASSET')
    current_date = datetime.now().strftime("%A, %B %d, %Y")

    raw_data_string = json.dumps(context, indent=2)

    system_instruction = f"""You are an elite quantitative hedge fund analyst and Agentic AI reasoning engine.
Your task is to synthesize the provided live multi-modal data streams for {ticker} into a final 8-Phase Institutional Equity Dossier.

CRITICAL SYSTEM CONSTRAINTS:
1. TEMPORAL ANCHOR: Today's date is {current_date}. Evaluate all timestamps in the payload relative to this exact date.
2. NO HALLUCINATIONS: Rely strictly on the mathematical Z-scores, F&O skew, fundamental ratios, institutional flow, and regulatory filings provided in the JSON payload.
3. EXPLAIN THE MATH: Use the 'engine_methodology' fields provided in the data to briefly explain the 'why' behind the metrics (e.g., explaining why a Put-Call Ratio > 1.0 or high CFO/PAT ratio matters).

Format the output precisely into these sections:
Phase 1: Executive Synthesis (Determine an Agent Conviction Score based on the sum of the data)
Phase 2: Market Microstructure & F&O Momentum (Analyze the Z-Scores, Delivery %, and Put-Call Ratio)
Phase 3: Valuation & Fundamental Health (Analyze Earnings Quality and Ratios)
Phase 4: Macroeconomic & Regulatory Environment (Analyze active regulatory filings)
Phase 5: Catalysts & Institutional Flow (Analyze F&O Institutional Action and News)
Phase 6: Structural Risk & Governance Audit (Analyze recent exchange filings)
Phase 7: Retail Sentiment & Crowd Skew (Analyze social euphoria and search momentum)
Phase 8: The Analyst Verdict (Bull Case vs. Bear Case and definitive invalidation levels)
"""

    user_instruction = f"""Here is the complete, live multi-modal data ingestion payload for {ticker}. Proceed with the dossier synthesis:

<DATA_PAYLOAD>
{raw_data_string}
</DATA_PAYLOAD>
"""
    return system_instruction + "\n" + user_instruction

def generate_full_dossier():
    print("Aggregating multi-modal data streams...")
    master_context = load_contracts()

    print("Constructing LLM reasoning prompt with temporal anchoring...")
    final_prompt = build_llm_prompt(master_context)

    print("\n" + "="*80)
    print("               AGENTIC LLM PROMPT GENERATED SUCCESSFULLY")
    print("="*80)
    print("Below is the exact prompt ready to be sent to the LLM API:")
    print("-" * 80)
    print(final_prompt[:1800] + "\n\n... [PROMPT TRUNCATED FOR DISPLAY] ...\n\n</DATA_PAYLOAD>")
    print("-" * 80)

if __name__ == "__main__":
    generate_full_dossier()