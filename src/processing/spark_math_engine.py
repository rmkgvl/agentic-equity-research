from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, expr
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType
import time
import os
import json

def start_spark_engine():
    print("Initializing Dual-Stream Agentic Math Engine with Statistical Z-Scores...")

    spark = SparkSession.builder \
        .appName("AgenticEquityMathEngine") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # --- 1. SCHEMAS ---
    market_schema = StructType([
        StructField("ticker", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("close", DoubleType(), True),
        StructField("volume", LongType(), True)
    ])

    bhavcopy_schema = StructType([
        StructField("ticker", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("delivery_pct", DoubleType(), True),
        StructField("block_deal_flag", StringType(), True)
    ])

    # --- 2. READ STREAMS ---
    market_stream = spark.readStream.format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "nifty50_market_data") \
        .option("startingOffsets", "earliest").load()

    bhavcopy_stream = spark.readStream.format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "nse_bhavcopy_data") \
        .option("startingOffsets", "earliest").load()

    # --- 3. EVENT-TIME WATERMARKING ---
    m_df = market_stream.selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), market_schema).alias("data")).select("data.*") \
        .withColumn("event_time", to_timestamp(col("timestamp"), "yyyy-MM-dd")) \
        .withWatermark("event_time", "2 days")

    b_df = bhavcopy_stream.selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), bhavcopy_schema).alias("data")).select("data.*") \
        .withColumn("event_time", to_timestamp(col("timestamp"), "yyyy-MM-dd")) \
        .withWatermark("event_time", "2 days")

    # --- 4. STREAM-STREAM INNER JOIN ---
    joined_stream = m_df.alias("m").join(
        b_df.alias("b"),
        expr("m.ticker = b.ticker AND m.event_time = b.event_time")
    ).select(
        col("m.ticker"), col("m.timestamp"), col("m.close"), col("m.volume"),
        col("b.delivery_pct"), col("b.block_deal_flag")
    )

    # --- 5. MEMORY SINK ---
    query = joined_stream.writeStream \
        .outputMode("append") \
        .format("memory") \
        .queryName("live_joined_market_data") \
        .start()

    time.sleep(5) # Allow streaming buffers to warm up

    # --- 6. EXECUTION LOOP (ROLLING ANALYTICS) ---
    try:
        while query.isActive:
            dossier_contract_df = spark.sql("""
                WITH WindowedMetrics AS (
                    SELECT
                        ticker, timestamp, close, volume, delivery_pct, block_deal_flag,
                        AVG(close) OVER (PARTITION BY ticker ORDER BY timestamp ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) as dma_20,
                        AVG(close) OVER (PARTITION BY ticker ORDER BY timestamp ROWS BETWEEN 49 PRECEDING AND CURRENT ROW) as dma_50,
                        AVG(close) OVER (PARTITION BY ticker ORDER BY timestamp ROWS BETWEEN 99 PRECEDING AND CURRENT ROW) as dma_100,
                        -- 30-Day Delivery Baseline
                        AVG(delivery_pct) OVER (PARTITION BY ticker ORDER BY timestamp ROWS BETWEEN 29 PRECEDING AND CURRENT ROW) as avg_delivery_30d,
                        -- 30-Day Price & Volume Baselines for Z-Scores
                        AVG(close) OVER (PARTITION BY ticker ORDER BY timestamp ROWS BETWEEN 29 PRECEDING AND CURRENT ROW) as avg_price_30d,
                        STDDEV(close) OVER (PARTITION BY ticker ORDER BY timestamp ROWS BETWEEN 29 PRECEDING AND CURRENT ROW) as std_price_30d,
                        AVG(volume) OVER (PARTITION BY ticker ORDER BY timestamp ROWS BETWEEN 29 PRECEDING AND CURRENT ROW) as avg_vol_30d,
                        STDDEV(volume) OVER (PARTITION BY ticker ORDER BY timestamp ROWS BETWEEN 29 PRECEDING AND CURRENT ROW) as std_vol_30d
                    FROM live_joined_market_data
                ),
                EnrichedMetrics AS (
                    SELECT
                        ticker, timestamp, close, delivery_pct, block_deal_flag, avg_delivery_30d,
                        ROUND(dma_20, 2) as dma_20, ROUND(dma_50, 2) as dma_50, ROUND(dma_100, 2) as dma_100,
                        ROUND(((close - dma_100) / dma_100) * 100, 2) as pct_from_100_dma,
                        ROUND((delivery_pct / avg_delivery_30d) * 100 - 100, 2) as delivery_surge_pct,
                        -- Z-Score Calculations: (Current - Mean) / Standard Deviation
                        ROUND((close - avg_price_30d) / NULLIF(std_price_30d, 0), 2) as price_z_score,
                        ROUND((volume - avg_vol_30d) / NULLIF(std_vol_30d, 0), 2) as volume_z_score
                    FROM WindowedMetrics
                )
                SELECT
                    ticker, timestamp as latest_trading_session, close as closing_price,
                    dma_20, dma_50, dma_100,
                    pct_from_100_dma as proximity_to_100_dma_pct,
                    dma_100 as invalidation_level,
                    price_z_score,
                    volume_z_score,
                    CASE
                        WHEN dma_20 > dma_50 THEN 'Bullish (Short-term above Medium-term)'
                        ELSE 'Bearish (Short-term below Medium-term)'
                    END as trend_alignment_status,
                    CONCAT(ROUND(delivery_pct, 2), '% (',
                           CASE WHEN delivery_surge_pct > 0 THEN '+' ELSE '' END,
                           delivery_surge_pct, '% vs 30-day avg of ', ROUND(avg_delivery_30d, 2), '%)') as delivery_to_traded_ratio,
                    block_deal_flag as institutional_block_footprints
                FROM EnrichedMetrics
                ORDER BY latest_trading_session DESC
                LIMIT 1
            """)

            pandas_contract = dossier_contract_df.toPandas()
            if not pandas_contract.empty:
                # Handle possible Nulls/NaNs from early window stages gracefully
                p_z = pandas_contract.iloc[0]['price_z_score']
                v_z = pandas_contract.iloc[0]['volume_z_score']

                output_dict = {
                    "ticker": pandas_contract.iloc[0]['ticker'],
                    "latest_trading_session": pandas_contract.iloc[0]['latest_trading_session'],
                    "closing_price": float(pandas_contract.iloc[0]['closing_price']),
                    "phase_2_microstructure": {
                        "dma_20": float(pandas_contract.iloc[0]['dma_20']),
                        "dma_50": float(pandas_contract.iloc[0]['dma_50']),
                        "dma_100": float(pandas_contract.iloc[0]['dma_100']),
                        "trend_alignment_status": pandas_contract.iloc[0]['trend_alignment_status'],
                        "proximity_to_100_dma_pct": float(pandas_contract.iloc[0]['proximity_to_100_dma_pct']),
                        "invalidation_level": float(pandas_contract.iloc[0]['invalidation_level']),
                        "price_z_score": float(p_z) if not pandas_contract.isna().iloc[0]['price_z_score'] else 0.0,
                        "volume_z_score": float(v_z) if not pandas_contract.isna().iloc[0]['volume_z_score'] else 0.0,
                        "delivery_to_traded_ratio": pandas_contract.iloc[0]['delivery_to_traded_ratio'],
                        "institutional_block_footprints": pandas_contract.iloc[0]['institutional_block_footprints']
                    }
                }

                # --- EXPLICIT HARDCODED PATH FOR SAVING ---
                TARGET_PATH = "/Users/raghavaraogvl/Desktop/Git_repos/agentic-equity-research/data/latest_quantitative_context.json"
                os.makedirs(os.path.dirname(TARGET_PATH), exist_ok=True)

                with open(TARGET_PATH, "w") as f:
                    json.dump(output_dict, f, indent=4)

                print(f"[{time.strftime('%X')}] AI Data Contract Exported directly to project root.")

            time.sleep(3)

    except KeyboardInterrupt:
        print("\nShutting down analytical engine...")
        query.stop()

if __name__ == "__main__":
    start_spark_engine()