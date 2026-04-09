import json
import glob
import math
from collections import defaultdict

def distance(lat1, lon1, lat2, lon2):
    return math.sqrt((lat1 - lat2)**2 + (lon1 - lon2)**2)

def analyze_mock():
    print("Loading mock files...")
    ais_files = glob.glob("data/ais_stream/*.json")
    sar_files = glob.glob("data/sar_batch/*.json")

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

    print("--- SAR vs AIS Correlation (Dark Ship Detection) ---")
    for sar in sar_data:
        # Check if there is an AIS signal nearby at roughly the same time (mock ignores exact time match for simplicity)
        nearby = [a for a in ais_data if distance(sar['lat'], sar['lon'], a['lat'], a['lon']) < 0.05]
        if not nearby:
            print(f"Dark Ship Detected by SAR: ID={sar['id']} at {sar['lat']},{sar['lon']}")

    print("\n--- Rendezvous Detection ---")
    # Group by timestamp to find vessels at the same time
    by_time = defaultdict(list)
    for a in ais_data:
        by_time[a['timestamp']].append(a)

    for ts, vessels in by_time.items():
        # Compare all pairs
        for i in range(len(vessels)):
            for j in range(i+1, len(vessels)):
                v1, v2 = vessels[i], vessels[j]
                if v1['mmsi'] != v2['mmsi']:
                    dist = distance(v1['lat'], v1['lon'], v2['lat'], v2['lon'])
                    # If very close and moving slowly
                    if dist < 0.05 and v1['speed'] < 0.02 and v2['speed'] < 0.02:
                        print(f"Rendezvous Detected at {ts} between {v1['mmsi']} and {v2['mmsi']} at {v1['lat']},{v1['lon']}")

if __name__ == "__main__":
    analyze_mock()
