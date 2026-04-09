import os
import json
import glob
import pandas as pd
from sklearn.ensemble import IsolationForest

try:
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col, avg, stddev, count, pandas_udf
    from pyspark.sql.types import DoubleType
    PYSPARK_AVAILABLE = True
except ImportError:
    PYSPARK_AVAILABLE = False

def run_local_anomaly_detection():
    print("--- Running Local Anomaly Detection (No PySpark) ---")
    ais_files = glob.glob("data/ais_stream/*.jsonl")
    
    all_data = []
    for f in ais_files:
        with open(f, 'r') as file:
            for line in file:
                all_data.append(json.loads(line.strip()))
    
    if not all_data:
        print("Data files not found. Run data_generator.py first.")
        return

    df = pd.DataFrame(all_data)
    
    # Simple behavior aggregation
    stats = df.groupby("mmsi").agg({
        "speed": "mean",
        "heading": "std"
    }).fillna(0).reset_index()
    
    # Train Isolation Forest
    model = IsolationForest(contamination=0.1, random_state=42)
    X = stats[['speed', 'heading']]
    model.fit(X)
    stats['anomaly_score'] = model.decision_function(X)
    
    print("Negative scores indicate anomalies.")
    print(stats.sort_values("anomaly_score")[["mmsi", "speed", "anomaly_score"]].to_string(index=False))

def train_and_score_anomalies_spark():
    spark = SparkSession.builder.appName("IsolationForest_Anomaly_Detection").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    
    try:
        ais_df = spark.read.json("data/ais_stream/*.jsonl")
    except:
        print("Data files not found.")
        return

    features_df = ais_df.groupBy("mmsi").agg(
        avg("speed").alias("avg_speed"),
        stddev("heading").alias("heading_stddev"),
        count("timestamp").alias("ping_count")
    ).fillna(0)

    pandas_features = features_df.toPandas()
    model = IsolationForest(contamination=0.1, random_state=42)
    X = pandas_features[['avg_speed', 'heading_stddev']]
    if not X.empty:
        model.fit(X)

    @pandas_udf(DoubleType())
    def predict_anomaly_score(avg_speed: pd.Series, heading_stddev: pd.Series) -> pd.Series:
        X_infer = pd.concat([avg_speed, heading_stddev], axis=1)
        return pd.Series(model.decision_function(X_infer))

    scored_df = features_df.withColumn("anomaly_score", predict_anomaly_score(col("avg_speed"), col("heading_stddev")))
    scored_df.orderBy("anomaly_score").show(truncate=False)

if __name__ == "__main__":
    if PYSPARK_AVAILABLE:
        train_and_score_anomalies_spark()
    else:
        run_local_anomaly_detection()
