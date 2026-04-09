import json
import glob
import pandas as pd
from sklearn.ensemble import IsolationForest

def analyze_anomalies():
    print("Loading mock files...")
    ais_files = glob.glob("data/ais_stream/*.json")

    ais_data = []
    for f in ais_files:
        with open(f, 'r') as file:
            for line in file:
                ais_data.append(json.loads(line.strip()))

    df = pd.DataFrame(ais_data)
    
    # Feature Engineering
    features = df.groupby('mmsi').agg(
        avg_speed=('speed', 'mean'),
        heading_stddev=('heading', 'std'),
        ping_count=('timestamp', 'count')
    ).fillna(0).reset_index()

    print("Training Isolation Forest Anomaly Detection Model...")
    # Initialize Isolation Forest
    # Contamination set high (0.3) just to ensure we see an anomaly score logic working on our small 3-ship dataset
    model = IsolationForest(contamination=0.3, random_state=42)
    
    X = features[['avg_speed', 'heading_stddev']]
    
    # Fit and Predict
    if not X.empty:
        features['is_anomaly'] = model.fit_predict(X)
        features['anomaly_score'] = model.decision_function(X)
        
        print("\n--- Isolation Forest Anomaly Scores ---")
        print("Negative scores (-1) indicate anomalies.")
        
        results = features.sort_values('anomaly_score')
        for _, row in results.iterrows():
            status = "ANOMALY" if row['is_anomaly'] == -1 else "NORMAL"
            print(f"Vessel {row['mmsi']} | Status: {status} | Score: {row['anomaly_score']:.3f} | Avg Speed: {row['avg_speed']:.3f} | Heading Variance: {row['heading_stddev']:.3f}")
    else:
        print("No data available to train the model.")

if __name__ == "__main__":
    analyze_anomalies()
