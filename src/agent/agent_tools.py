import os
import sys
import concurrent.futures
import subprocess
import json

# --- PATH RESOLUTION ---
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from reasoning.fundamental_ingestion_engine import run_fundamental_ingestion
from reasoning.regulatory_ingestion_engine import run_regulatory_ingestion
from reasoning.governance_disclosure_engine import run_governance_ingestion
from reasoning.search_momentum_engine import run_search_momentum_ingestion
from reasoning.sentiment_ingestion_engine import run_sentiment_ingestion
from reasoning.derivatives_ingestion_engine import run_derivatives_ingestion
from reasoning.institutional_flow_engine import run_institutional_flow_ingestion
from reasoning.qualitative_ingestion_engine import run_qualitative_ingestion
from processing.spark_math_engine import run_spark_math

def trigger_kafka_producers(ticker: str):
    """Runs the Kafka producers synchronously to ensure PySpark has fresh data to read."""
    print(f"[TOOL] Waking up Kafka producers for {ticker}...")
    subprocess.run([sys.executable, "src/ingestion/bhavcopy_producer.py", ticker], check=True)
    subprocess.run([sys.executable, "src/ingestion/nse_jugaad_producer.py", ticker], check=True)

def load_specific_contracts(ticker: str, phases: list) -> dict:
    """Helper to load only the JSON files relevant to the specific tool."""
    BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..', 'data'))
    context = {}
    for phase in phases:
        filepath = os.path.join(BASE_DIR, f"{ticker}_{phase}_context.json")
        if os.path.exists(filepath):
            with open(filepath, "r") as f:
                context[phase] = json.load(f)
    return context

def quantitative_research_tool(ticker: str) -> dict:
    """
    TOOL 1: The Quantitative Gateway.
    Executes structural, numerical, flow, and balance sheet operations concurrently.
    """
    print(f"[TOOL] Triggering Concurrent Quantitative Track for {ticker}...")

    trigger_kafka_producers(ticker)

    with concurrent.futures.ThreadPoolExecutor() as executor:
        futures = [
            executor.submit(run_spark_math, ticker),
            executor.submit(run_fundamental_ingestion, ticker),
            executor.submit(run_derivatives_ingestion, ticker),
            executor.submit(run_institutional_flow_ingestion, ticker)
        ]
        concurrent.futures.wait(futures)

    return load_specific_contracts(ticker, ["quantitative", "fundamental", "derivatives", "flow"])

def qualitative_research_tool(ticker: str) -> dict:
    """
    TOOL 2: The Qualitative Gateway.
    Executes all narrative, regulatory, and sentiment parsing concurrently.
    """
    print(f"[TOOL] Triggering Concurrent Qualitative Track for {ticker}...")

    with concurrent.futures.ThreadPoolExecutor() as executor:
        futures = [
            executor.submit(run_qualitative_ingestion, ticker),
            executor.submit(run_regulatory_ingestion, ticker),
            executor.submit(run_governance_ingestion, ticker),
            executor.submit(run_search_momentum_ingestion, ticker),
            executor.submit(run_sentiment_ingestion, ticker)
        ]
        concurrent.futures.wait(futures)

    return load_specific_contracts(ticker, ["qualitative", "regulatory", "governance", "momentum", "sentiment"])

def macro_sector_research_tool(sector_index: str) -> dict:
    """
    MACRO TOOL: The single API Gateway called by Agent 3.
    """
    print(f"[TOOL] Triggering Macro Sector Track for {sector_index}...")
    with concurrent.futures.ThreadPoolExecutor() as executor:
        futures = [
            executor.submit(run_qualitative_ingestion, sector_index),
            executor.submit(run_regulatory_ingestion, sector_index),
            executor.submit(run_institutional_flow_ingestion, sector_index),
            executor.submit(run_sentiment_ingestion, sector_index)
        ]
        concurrent.futures.wait(futures)
    return load_specific_contracts(sector_index, ["qualitative", "regulatory", "flow", "sentiment"])