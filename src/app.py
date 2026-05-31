import streamlit as st
import json
import os
import sys
from datetime import datetime
import google.generativeai as genai

# Add the root directory to the path just to be safe
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

# --- DIRECT IMPORTS (Removed the 'src.' prefix) ---
from reasoning.fundamental_ingestion_engine import run_fundamental_ingestion
from reasoning.regulatory_ingestion_engine import run_regulatory_ingestion
from reasoning.governance_disclosure_engine import run_governance_ingestion
from reasoning.search_momentum_engine import run_search_momentum_ingestion
from reasoning.derivatives_ingestion_engine import run_derivatives_ingestion

LLM_CONFIGURED = False
api_key = os.environ.get("GEMINI_API_KEY")
if api_key:
    genai.configure(api_key=api_key)
    LLM_CONFIGURED = True

# --- 2. THE MASTER PROMPT COMPILER ---
def compile_master_prompt(ticker, current_date):
    """Loads all 9 JSON data contracts and packages them for the AI."""
    from src.reasoning.llm_dossier_agent import load_contracts, build_llm_prompt

    # Load whatever fresh data just got scraped or streamed
    master_context = load_contracts()

    raw_data_string = json.dumps(master_context, indent=2)

    # This is the exact comprehensive brief your data engineering pipeline built
    system_instruction = f"""You are an elite quantitative hedge fund analyst and Agentic AI reasoning engine.
Your task is to synthesize the provided live multi-modal data streams for {ticker} into a final 8-Phase Institutional Equity Dossier.

CRITICAL SYSTEM CONSTRAINTS:
1. TEMPORAL ANCHOR: Today's date is {current_date}. Evaluate all timestamps in the payload relative to this exact date.
2. NO HALLUCINATIONS: Rely strictly on the mathematical Z-scores, F&O skew, fundamental ratios, institutional flow, and regulatory filings provided in the JSON payload.
3. EXPLAIN THE MATH: Use the 'engine_methodology' fields provided in the data to briefly explain the 'why' behind the metrics.

Format your entire response using Markdown. Use clear headings for each of the 8 phases so the UI can parse them, or output the response cleanly.
"""
    user_instruction = f"Proceed with the dossier synthesis for {ticker}:\n\n<DATA_PAYLOAD>\n{raw_data_string}\n</DATA_PAYLOAD>"

    return system_instruction + "\n" + user_instruction


# --- 3. SIDEBAR PANEL UPDATE ---
with st.sidebar:
    st.title("🦅 Agentic Research Desk")
    target_ticker = st.text_input("Enter NSE Ticker Symbol:", value="RELIANCE").upper().strip()

    # Optional: Allow inputting key directly into UI if env var isn't set
    if not LLM_CONFIGURED:
        user_key = st.text_input("Enter Gemini API Key:", type="password")
        if user_key:
            genai.configure(api_key=user_key)
            LLM_CONFIGURED = True

    st.markdown("---")
    analyze_clicked = st.button("🚀 Run Multi-Modal Pipeline", use_container_width=True)

# --- 4. PIPELINE EXECUTION LOOP ---
if analyze_clicked:
    if LLM_CONFIGURED:
        with st.spinner(f"Step 1: Running scraping clusters for {target_ticker}..."):
            # Execute your backend data collection engines
            run_fundamental_ingestion(target_ticker)
            run_regulatory_ingestion(target_ticker)
            run_governance_ingestion(target_ticker)
            run_search_momentum_ingestion(target_ticker)
            run_derivatives_ingestion(target_ticker)

        with st.spinner("Step 2: Compiling data payload & activating Gemini reasoning layer..."):
            current_date_str = datetime.now().strftime("%A, %B %d, %Y")
            final_prompt = compile_master_prompt(target_ticker, current_date_str)

            # Fire the call to Gemini Pro
            model = genai.GenerativeModel('gemini-2.5-flash')

            # Call the API and cache it into session state so it stays on screen
            response = model.generate_content(final_prompt)
            st.session_state["ai_analysis_output"] = response.text
            st.success("Dossier Generation Complete!")
    else:
        st.error("Please configure your Gemini API Key in your environment variables or sidebar before running.")

# --- 5. RENDER THE LIVE OUTPUT IN THE MAIN TABS ---
# Inside your UI Tabs code, instead of hardcoded strings, you can now display the raw output:
tabs = st.tabs(["📊 Live AI Generated Dossier", "🗂 Raw Ingested Data Contracts"])

with tabs[0]:
    st.subheader("Final Synthesis Record")
    if "ai_analysis_output" in st.session_state:
        # Streamlit natively handles formatting the markdown neatly on screen
        st.markdown(st.session_state["ai_analysis_output"])
    else:
        st.info("Input a ticker symbol on the sidebar and execute the pipeline to generate your first live AI research dossier.")

with tabs[1]:
    st.subheader("Underlying Multimodal JSON Streams")
    # Show your st.json widgets here so you can audit the raw files manually