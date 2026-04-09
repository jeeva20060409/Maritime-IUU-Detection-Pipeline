import logging
import pandas as pd
import numpy as np
from sklearn.ensemble import IsolationForest

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s: %(message)s')

try:
    import os
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col, window, max as spark_max, avg, stddev, pandas_udf
    from pyspark.sql.types import DoubleType
    PYSPARK_AVAILABLE = True
except ImportError:
    PYSPARK_AVAILABLE = False
    logging.warning("PySpark libraries not found in this environment and failed to download.")
    logging.warning("Falling back to local pure-Python simulation mode for Dark Ship detection!")

def run_pyspark_pipeline():
    logging.info("Initializing massive-scale PySpark workflow...")
    
    global_model = IsolationForest(contamination=0.1, random_state=42)
    dummy_baseline = pd.DataFrame({
        'avg_speed': np.random.normal(0.01, 0.002, 100),
        'heading_stddev': np.random.normal(0.0, 0.1, 100)
    })
    global_model.fit(dummy_baseline)

    @pandas_udf(DoubleType())
    def predict_anomaly_score(avg_speed: pd.Series, heading_stddev: pd.Series) -> pd.Series:
        X_infer = pd.concat([avg_speed, heading_stddev], axis=1)
        return pd.Series(global_model.decision_function(X_infer))

    spark = SparkSession.builder \
        .appName("AIS_Dark_Activity_Anomaly_Detector") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("WARN")

    stream_df = spark.readStream \
        .format("json") \
        .schema("mmsi STRING, timestamp TIMESTAMP, lat DOUBLE, lon DOUBLE, heading DOUBLE, speed DOUBLE") \
        .load("data/ais_stream/")

    windowed_df = stream_df \
        .withWatermark("timestamp", "10 seconds") \
        .groupBy(
            col("mmsi"),
            window(col("timestamp"), "10 seconds")
        ) \
        .agg(
            spark_max("timestamp").alias("last_seen_in_window"),
            avg("speed").alias("avg_speed"),
            stddev("heading").alias("heading_stddev")
        ).fillna(0.0)

    scored_stream = windowed_df.withColumn(
        "anomaly_score", 
        predict_anomaly_score(col("avg_speed"), col("heading_stddev"))
    )

    query = scored_stream.writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .start()

    query.awaitTermination()


def run_fallback_simulation():
    logging.info("Executing local pure Python mock simulation.")
    import json
    import glob
    from datetime import datetime
    
    ais_files = sorted(glob.glob("data/ais_stream/*.json"))
    last_seen = {}
    
    for file_path in ais_files:
        batch_records = []
        with open(file_path, 'r') as f:
            for line in f:
                batch_records.append(json.loads(line.strip()))
                
        if not batch_records:
            continue
            
        for record in batch_records:
            mmsi = record["mmsi"]
            timestamp = record["timestamp"]
            last_seen[mmsi] = timestamp
            
        current_stream_time = max(datetime.fromisoformat(ts) for ts in last_seen.values())
        
        for mmsi, last_ts in list(last_seen.items()):
            dt = datetime.fromisoformat(last_ts)
            gap = (current_stream_time - dt).total_seconds()
            
            if gap > 15:
                logging.error(f"[STREAMING ALERT] Vessel {mmsi} lost signal! Gone DARK. Last seen {gap}s ago at {last_ts}")
                del last_seen[mmsi]
                
    logging.info("Stream processing completed.")

if __name__ == "__main__":
    if PYSPARK_AVAILABLE:
        run_pyspark_pipeline()
    else:
        run_fallback_simulation()
