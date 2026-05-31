def analyze_text_sentiment(text_list: list) -> dict:
    # Production keyword matrix for retail market sentiment
    euphoria_words = ['bullish', 'breakout', 'multibagger', 'target', 'upper circuit', 'buy', 'rally', 'rocket', 'moon', 'long']
    panic_words = ['crash', 'panic', 'dump', 'lower circuit', 'sell', 'loss', 'fraud', 'trap', 'scam', 'dumping', 'bearish']

    euphoria_count = 0
    panic_count = 0
    total_tokens = 0

    for text in text_list:
        content = text.lower()
        euphoria_count += sum(content.count(word) for word in euphoria_words)
        panic_count += sum(content.count(word) for word in panic_words)
        total_tokens += len(content.split())

    if total_tokens == 0:
        return {"sentiment_skew": "NEUTRAL", "retail_excitement_ratio": 1.0}

    # Calculate Skew
    if euphoria_count > (panic_count * 1.5):
        skew = "EUPHORIC"
    elif panic_count > (euphoria_count * 1.5):
        skew = "PANICKED"
    else:
        skew = "NEUTRAL"

    # Ratio computation utilizing Laplace Smoothing
    ratio = round((euphoria_count + 1) / (panic_count + 1), 2)

    # --- NEW: METHODOLOGY GLOSSARY ---
    methodology = {
        "formula_smoothing": "Ratio calculation utilizes Laplace Smoothing (Count + 1) to prevent ZeroDivisionError, standard in NLP Naive Bayes sentiment probability models.",
        "skew_thresholds": "Classified as EUPHORIC if bullish frequency exceeds bearish frequency by >1.5x (150%), rooted in Behavioral Finance momentum indicators.",
        "operator_risk": "Derived from Humphrey B. Neill's 'Theory of Contrary Opinion'. A ratio > 3.0 indicates extreme retail clustering, historically correlating with institutional distribution phases."
    }

    return {
        "social_sentiment_skew": skew,
        "retail_bull_bear_ratio": ratio,
        "volume_of_chatter_tokens": total_tokens,
        "methodology_references": methodology
    }

def run_sentiment_ingestion(ticker: str):
    print(f"\n[{ticker}] Launching LIVE Social Sentiment Ingestion Pipeline...")

    raw_chatter = fetch_live_retail_chatter(ticker)
    sentiment_metrics = analyze_text_sentiment(raw_chatter)

    # Construct the Upgraded Phase 7 Data Contract
    sentiment_payload = {
        "ticker": ticker,
        "ingestion_timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "Phase 7: Retail Sentiment & Contrarian Indicators": {
            "social_sentiment_skew": sentiment_metrics["social_sentiment_skew"],
            "retail_bull_bear_ratio": sentiment_metrics["retail_bull_bear_ratio"],
            "operator_manipulation_risk": "LOW" if sentiment_metrics["retail_bull_bear_ratio"] < 3.0 else "MEDIUM (High retail clustering)",
            "raw_chatter_density_tokens": sentiment_metrics["volume_of_chatter_tokens"]
        },
        "engine_methodology": sentiment_metrics["methodology_references"]
    }

    TARGET_PATH = "/Users/raghavaraogvl/Desktop/Git_repos/agentic-equity-research/data/latest_sentiment_context.json"
    os.makedirs(os.path.dirname(TARGET_PATH), exist_ok=True)

    with open(TARGET_PATH, "w") as f:
        json.dump(sentiment_payload, f, indent=4)

    print(f"[SUCCESS] Real Retail Sentiment Data Exported to: {TARGET_PATH}\n")