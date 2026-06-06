import streamlit as st
import os
import sys
import google.generativeai as genai

# Ensure the src directory is correctly mapped so Python can find the agent, reasoning, and processing folders
sys.path.append(os.path.abspath(os.path.dirname(__file__)))

# Import the new hierarchical agents
from agent.hierarchical_agents import agent_1_single_equity_researcher, agent_2_comparative_supervisor, agent_3_sector_analyst

# Ensure the Gemini API Key is active
api_key = os.environ.get("GEMINI_API_KEY")
if api_key:
    genai.configure(api_key=api_key)
else:
    st.error("GEMINI_API_KEY environment variable is missing. Please configure it to proceed.")
    st.stop()

st.set_page_config(layout="wide", page_title="Agentic Research Desk")
st.title("🦅 Agentic Institutional Research Desk")

# Clean, Unified UI Mode Selector
analysis_mode = st.radio(
    "Select Analysis Workspace Mode:",
    ["Single Equity Analysis", "Comparative Equity Analysis", "Sector Analysis"],
    horizontal=True
)

st.markdown("---")

# The Single Prompt Bar
user_prompt = st.text_input(
    label="Enter Target Asset / Assets / Sector Index:",
    placeholder="e.g., RELIANCE  |  TCS, INFY  |  NIFTY_IT",
    help="For comparative analysis, separate the two tickers with a comma."
)

if st.button("🚀 Execute Agentic Workflow", use_container_width=True):
    if not user_prompt:
        st.warning("Please provide a valid input.")
        st.stop()

    try:
        if analysis_mode == "Single Equity Analysis":
            ticker = user_prompt.upper().strip()
            with st.spinner(f"Agent 1 (Researcher) executing parallel tools for {ticker}..."):
                final_output = agent_1_single_equity_researcher(ticker)
                st.success(f"Dossier Generation Complete for {ticker}!")
                st.markdown(final_output)

        elif analysis_mode == "Comparative Equity Analysis":
            tickers = [t.strip().upper() for t in user_prompt.split(",")]
            if len(tickers) != 2:
                st.error("Comparative mode requires exactly two tickers separated by a comma (e.g., TCS, INFY).")
                st.stop()

            with st.spinner(f"Agent 2 (Supervisor) is orchestrating analysis for {tickers[0]} vs {tickers[1]}..."):
                final_output = agent_2_comparative_supervisor(tickers[0], tickers[1])
                st.success("Comparative Analysis Complete!")
                st.markdown(final_output)

        elif analysis_mode == "Sector Analysis":
            sector = user_prompt.upper().strip()

            with st.spinner(f"Agent 3 (Macro Analyst) compiling top-down sector topology for {sector}..."):
                final_output = agent_3_sector_analyst(sector)
                st.success(f"Sector Synthesis Complete for {sector}!")
                st.markdown(final_output)


    except Exception as e:
        st.error(f"Execution Error: {str(e)}")