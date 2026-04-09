import os
import json
import time
import math
from datetime import datetime, timedelta, timezone

AIS_DIR = "data/ais_stream"
SAR_DIR = "data/sar_batch"

os.makedirs(AIS_DIR, exist_ok=True)
os.makedirs(SAR_DIR, exist_ok=True)

class Vessel:
    def __init__(self, mmsi, lat, lon, heading, speed, dark_start=None, dark_end=None):
        self.mmsi = mmsi
        self.lat = lat
        self.lon = lon
        self.heading = heading
        self.speed = speed # degrees per tick for simplicity
        self.dark_start = dark_start
        self.dark_end = dark_end

    def update_position(self, current_time):
        self.lat += self.speed * math.cos(math.radians(self.heading))
        self.lon += self.speed * math.sin(math.radians(self.heading))
        return {
            "mmsi": self.mmsi,
            "timestamp": current_time.isoformat(),
            "lat": round(self.lat, 4),
            "lon": round(self.lon, 4),
            "heading": self.heading,
            "speed": self.speed
        }

def generate_data():
    current_time = datetime.now(timezone.utc)
    
    # 3 vessels: Normal, Smuggler (goes dark), Receiver (rendezvous with smuggler)
    v1 = Vessel(mmsi="111111111", lat=34.0, lon=-118.0, heading=90, speed=0.01) # Normal
    
    # Smuggler: Goes dark between T+10 and T+40
    v2 = Vessel(mmsi="222222222", lat=34.5, lon=-117.5, heading=270, speed=0.015, 
                dark_start=current_time + timedelta(seconds=10),
                dark_end=current_time + timedelta(seconds=40))
                
    # Receiver: sits at a fixed location waiting for v2
    v3 = Vessel(mmsi="333333333", lat=34.5, lon=-117.2, heading=0, speed=0.00) 

    vessels = [v1, v2, v3]
    
    print("Starting data generation. Press Ctrl+C to stop.")
    try:
        tick = 0
        while tick <= 60: # Run for 60 ticks/seconds
            batch = []
            for v in vessels:
                state = v.update_position(current_time)
                
                # Check dark activity logic
                is_dark = False
                if v.dark_start and v.dark_end:
                    if v.dark_start <= current_time <= v.dark_end:
                        is_dark = True
                
                if not is_dark:
                    batch.append(state)
            
            # Write AIS batch
            if batch:
                file_path = os.path.join(AIS_DIR, f"ais_{int(current_time.timestamp())}.jsonl")
                with open(file_path, 'w') as f:
                    for record in batch:
                        f.write(json.dumps(record) + '\n')
            
            # SAR Snapshot Generation (At T+25, when v2 is dark)
            if tick == 25:
                sar_records = []
                for v in vessels:
                    sar_records.append({
                        "id": f"sar_{v.mmsi}_{int(current_time.timestamp())}",
                        "timestamp": current_time.isoformat(),
                        "lat": round(v.lat, 4),
                        "lon": round(v.lon, 4),
                        "confidence": 0.95
                    })
                sar_path = os.path.join(SAR_DIR, f"sar_{int(current_time.timestamp())}.jsonl")
                with open(sar_path, 'w') as f:
                    for record in sar_records:
                        f.write(json.dumps(record) + '\n')
                print(f"Generated SAR snapshot at {current_time.isoformat()}")

            print(f"Tick {tick}: Generated AIS batch")
            
            current_time += timedelta(seconds=1)
            tick += 1
            # removed time.sleep(1)
        print("Data generation complete.")
    except KeyboardInterrupt:
        print("Data generation stopped.")

if __name__ == "__main__":
    generate_data()
