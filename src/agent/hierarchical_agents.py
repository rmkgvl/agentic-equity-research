import os
import sys
import json
from datetime import datetime
import google.generativeai as genai

# --- PATH RESOLUTION ---
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

# Import the targeted tools
from agent.agent_tools import quantitative_research_tool, qualitative_research_tool, macro_sector_research_tool

def agent_1_single_equity_researcher(ticker: str) -> str:
    """
    AGENT 1: The Worker.
    Operates autonomously using parallel tool calling for Quant and Qual tracks.
    """
    print(f"[AGENT 1] Initiating autonomous research protocol for {ticker}...")
    current_date = datetime.now().strftime("%A, %B %d, %Y")

    # 1. Bind BOTH tools to the LLM
    model = genai.GenerativeModel(
        model_name='gemini-2.5-flash',
        tools=[quantitative_research_tool, qualitative_research_tool],
        system_instruction=f"You are Agent 1: The Quantitative Equity Researcher. Today is {current_date}."
    )

    chat = model.start_chat(enable_automatic_function_calling=True)

    # 2. Instruct the Agent to use BOTH tools simultaneously
    prompt = f"""
    I need you to generate a highly detailed 8-Phase Institutional Equity Dossier for the ticker: {ticker}.
    
    CRITICAL INSTRUCTION: You MUST use BOTH of your provided tools (`quantitative_research_tool` AND `qualitative_research_tool`) 
    to extract the complete, multi-modal live market data for {ticker}. 
    
    Execute them to gather the JSON payloads, and then synthesize the combined results.
    
    ACCESSIBILITY & UX REQUIREMENT: The end-user reading this report may not be a deep financial expert. 
    Whenever you introduce a technical metric (e.g., P/E Ratio, RoCE, 100-DMA, Block Deals, CFO/PAT), you MUST provide a brief, one-sentence plain-English definition so the user does not feel overwhelmed. 
    
    Format your response with clear headings. Explain the mathematical methodologies behind the metrics simply, and flag any critical data gaps.
    
    CRITICAL CONSTRAINT: You are acting as a data feed for a senior portfolio manager. Do NOT output raw JSON arrays or conversational filler. Condense your findings into dense, high-signal bullet points. Maximum length: 800 words.
    """

    response = chat.send_message(prompt)
    return response.text

def agent_2_comparative_supervisor(ticker_1: str, ticker_2: str) -> str:
    """
    AGENT 2: The Supervisor.
    Uses Agent 1 to research two equities independently, then compares them.
    """
    print(f"[AGENT 2] Supervising comparative analysis between {ticker_1} and {ticker_2}...")

    dossier_1 = agent_1_single_equity_researcher(ticker_1)
    dossier_2 = agent_1_single_equity_researcher(ticker_2)

    prompt = f"""You are Agent 2: The Lead Portfolio Manager.
    I have delegated the raw data analysis to my Junior Researcher (Agent 1). 
    Agent 1 has provided two complete, isolated research dossiers for {ticker_1} and {ticker_2}.
    
    Your task is to read both dossiers and output a definitive 'Comparative Institutional Analysis'.
    
    ACCESSIBILITY & UX REQUIREMENT: Frame your comparison so that a standard retail investor can easily follow your logic. Briefly define complex financial jargon before declaring which stock wins a specific category.
    
    Structure your response with:
    1. Microstructure & Technical Showdown (Who has the better momentum? Briefly explain the technical indicators used)
    2. Fundamental & Valuation Contrast (Who is cheaper/healthier? Briefly explain the valuation ratios used)
    3. Narrative & Catalyst Divergence (Who has the better forward visibility?)
    4. Final Verdict: Which equity presents the superior risk-adjusted opportunity today and why?
    
    <DOSSIER 1 - {ticker_1}>
    {dossier_1}
    </DOSSIER 1>
    
    <DOSSIER 2 - {ticker_2}>
    {dossier_2}
    </DOSSIER 2>
    """

    model = genai.GenerativeModel('gemini-2.5-flash')
    response = model.generate_content(prompt)
    return response.text

def agent_3_sector_analyst(sector_index: str) -> str:
    """
    AGENT 3: The Macro Analyst.
    Operates autonomously utilizing its specialized macro tool.
    """
    print(f"[AGENT 3] Initiating autonomous macro protocol for {sector_index}...")
    current_date = datetime.now().strftime("%A, %B %d, %Y")

    model = genai.GenerativeModel(
        model_name='gemini-2.5-flash',
        tools=[macro_sector_research_tool],
        system_instruction=f"You are Agent 3: The Macro Thematic Analyst. Today is {current_date}."
    )

    chat = model.start_chat(enable_automatic_function_calling=True)

    prompt = f"""
    Analyze the top-down macro environment for the {sector_index} sector.
    
    You MUST use your provided `macro_sector_research_tool` to extract the live data for {sector_index}.
    
    ACCESSIBILITY & UX REQUIREMENT: Ensure that macroeconomic terms (e.g., Institutional Flow, Liquidity, Regulatory Tailwinds) are briefly defined in plain English so a non-technical user can understand the sector's health.
    
    Structure your response with:
    1. Macro Policy & Regulatory Environment
    2. Sector Liquidity & Institutional Flow
    3. Narrative & Sentiment Topology
    4. Thematic Verdict (Bullish, Bearish, or Neutral for the sector)
    """

    response = chat.send_message(prompt)
    return response.text