import json
import glob
from collections import defaultdict
from datetime import datetime

def process_stream_locally():
    print("Starting Streaming AIS Simulator...")
    # Get all JSON files representing the stream
    ais_files = sorted(glob.glob("data/ais_stream/*.json"))
    
    # Stateful Memory
    last_seen = {}
    
    # Simulating micro-batches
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
            # Update state with the newest timestamp
            last_seen[mmsi] = timestamp
            
        # Determine the current stream time (watermark proxy)
        current_stream_time = max(datetime.fromisoformat(ts) for ts in last_seen.values())
        
        # Detect Dark Activity: No signal for > 15 seconds
        for mmsi, last_ts in list(last_seen.items()):
            dt = datetime.fromisoformat(last_ts)
            gap = (current_stream_time - dt).total_seconds()
            
            if gap > 15:
                print(f"[ALERT] Vessel {mmsi} lost signal! Gone DARK. Last seen {gap}s ago at {last_ts}")
                # Remove from tracking to avoid duplicate alerts (or we could just flag it)
                del last_seen[mmsi]
                
    print("Stream processing completed.")

if __name__ == "__main__":
    process_stream_locally()
