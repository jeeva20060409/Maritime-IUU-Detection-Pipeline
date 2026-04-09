import logging
import math

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s: %(message)s')

try:
    import os
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col, udf, spark_partition_id
    from pyspark.sql.types import StringType
    import h3
    PYSPARK_AVAILABLE = True
except ImportError:
    PYSPARK_AVAILABLE = False
    logging.warning("PySpark or Uber H3 libraries not found. They failed to download due to current environment constraints.")
    logging.warning("Falling back to local pure-Python simulation mode for Rendezvous detection!")

H3_RESOLUTION = 8

def analyze_rendezvous_and_sar_production():
    logging.info("Initializing Big Data Batch Workflow via PySpark...")
    spark = SparkSession.builder \
        .appName("Rendezvous_SAR_Analyzer_H3_Optimized") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("WARN")

    try:
        ais_df = spark.read.json("data/ais_stream/*.json")
        sar_df = spark.read.json("data/sar_batch/*.json")
    except Exception as e:
        logging.error("Data files not found. Run data_generator.py first.")
        return

    @udf(returnType=StringType())
    def get_h3_index(lat, lon):
        try:
            return h3.latlng_to_cell(lat, lon, H3_RESOLUTION)
        except:
            return None

    ais_indexed = ais_df.withColumn("h3_index", get_h3_index(col("lat"), col("lon")))
    sar_indexed = sar_df.withColumn("h3_index", get_h3_index(col("lat"), col("lon")))

    print("--- SAR vs AIS Correlation (Dark Ship Detection) ---")
    ais_a = ais_indexed.alias("ais")
    sar_a = sar_indexed.alias("sar")
    
    dark_ships_df = sar_a.join(ais_a, col("sar.h3_index") == col("ais.h3_index"), "leftanti")
    
    print("Dark Ships Detected by SAR (No AIS signal in the same ~0.5km hex):")
    dark_ships_df.select("sar.id", "sar.timestamp", "sar.lat", "sar.lon", "sar.h3_index").show(truncate=False)

    print("--- Rendezvous Detection ---")
    ais_v1 = ais_indexed.alias("v1")
    ais_v2 = ais_indexed.alias("v2")
    
    rendezvous_cond = (
        (col("v1.mmsi") < col("v2.mmsi")) & 
        (col("v1.timestamp") == col("v2.timestamp")) &
        (col("v1.h3_index") == col("v2.h3_index")) & 
        (col("v1.speed") < 0.02) & 
        (col("v2.speed") < 0.02)
    )

    rendezvous_df = ais_v1.join(ais_v2, rendezvous_cond) \
        .select(
            col("v1.timestamp"), 
            col("v1.h3_index"),
            col("v1.mmsi").alias("Vessel_1"), 
            col("v2.mmsi").alias("Vessel_2")
        )
        
    print("Detected Rendezvous Events via H3 Indices:")
    rendezvous_df.show(truncate=False)


def run_fallback_simulation():
    logging.info("Executing local Python cross-reference for SAR and rendezvous.")
    import json
    import glob
    from collections import defaultdict

    def distance(lat1, lon1, lat2, lon2):
        return math.sqrt((lat1 - lat2)**2 + (lon1 - lon2)**2)

    ais_files = glob.glob("data/ais_stream/*.jsonl")
    sar_files = glob.glob("data/sar_batch/*.jsonl")

    ais_data = []
    for f in ais_files:
        with open(f, 'r') as file:
            for line in file:
                ais_data.append(json.loads(line.strip()))
                
    sar_data = []
    for f in sar_files:
        with open(f, 'r') as file:
            for line in file:
                sar_data.append(json.loads(line.strip()))

    logging.info("--- SAR vs AIS Correlation (Dark Ship Detection) ---")
    for sar in sar_data:
        nearby = [a for a in ais_data if distance(sar['lat'], sar['lon'], a['lat'], a['lon']) < 0.05]
        if not nearby:
            logging.error(f"[SAR BATCH] Dark Ship Detected by SAR: ID={sar['id']} at {sar['lat']},{sar['lon']}")

    logging.info("--- Rendezvous Detection ---")
    by_time = defaultdict(list)
    for a in ais_data:
        by_time[a['timestamp']].append(a)

    for ts, vessels in by_time.items():
        for i in range(len(vessels)):
            for j in range(i+1, len(vessels)):
                v1, v2 = vessels[i], vessels[j]
                if v1['mmsi'] != v2['mmsi']:
                    dist = distance(v1['lat'], v1['lon'], v2['lat'], v2['lon'])
                    if dist < 0.05 and v1['speed'] < 0.02 and v2['speed'] < 0.02:
                        logging.warning(f"Rendezvous Detected at {ts} between {v1['mmsi']} and {v2['mmsi']}")

if __name__ == "__main__":
    if PYSPARK_AVAILABLE:
        analyze_rendezvous_and_sar_production()
    else:
        run_fallback_simulation()
