import os
import json
import glob
import asyncio
import math
import sqlite3
from datetime import datetime
from typing import Optional
import h3
import pandas as pd
from sklearn.ensemble import IsolationForest
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query, status
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# SQLite Initialization
DB_FILE = "alerts.db"
AIS_DIR = "data/ais_stream"
SAR_DIR = "data/sar_batch"

def init_db():
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute('''CREATE TABLE IF NOT EXISTS alerts
                 (id INTEGER PRIMARY KEY AUTOINCREMENT, type TEXT, message TEXT, time TEXT)''')
    conn.commit()
    conn.close()

def save_alert_to_db(alert_type, message, time_str):
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute("INSERT INTO alerts (type, message, time) VALUES (?, ?, ?)", (alert_type, message, time_str))
    conn.commit()
    alert_id = c.lastrowid
    conn.close()
    return alert_id

def load_recent_alerts():
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute("SELECT id, type, message, time FROM alerts ORDER BY id DESC LIMIT 50")
    rows = c.fetchall()
    conn.close()
    return [{"id": r[0], "type": r[1], "message": r[2], "time": r[3]} for r in rows]

# Websocket Connection Manager
class ConnectionManager:
    def __init__(self):
        self.active_connections: list[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: dict):
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception:
                pass

manager = ConnectionManager()

# Global Memory State
class SimulationState:
    def __init__(self):
        self.tick = 0
        self.processed_files = set()
        self.processed_sar_files = set()
        self.active_count = 0
        self.anomaly_count = 0
        self.dark_count = 0
        self.vessels = {} # MMSI -> Object
        self.alerts = []
        self.model = IsolationForest(contamination=0.1, random_state=42)
        self.model_trained = False

state = SimulationState()

def add_alert(alert_type, message):
    time_str = datetime.now().strftime("%H:%M:%S")
    alert_id = save_alert_to_db(alert_type, message, time_str)
    state.alerts.insert(0, {
        "id": alert_id,
        "type": alert_type,
        "message": message,
        "time": time_str
    })
    if len(state.alerts) > 50:
        state.alerts.pop()

async def process_sar_data(sar_records):
    """Cross-references SAR data with AIS to find dark ships."""
    ais_indices = {v['h3'] for v in state.vessels.values() if v['visible']}
    
    for sar in sar_records:
        sar_h3 = h3.latlng_to_cell(sar['lat'], sar['lon'], 8)
        if sar_h3 not in ais_indices:
            add_alert("DANGER", f"[SAR CROSS-REF] Dark Vessel detected! Physical ship at {sar['lat']}, {sar['lon']} has NO AIS signal.")
            state.dark_count += 1

async def process_ais_data(data):
    """Integrates H3 indexing and ML scoring for a batch of AIS data."""
    batch_vessels = []
    
    # 1. H3 Indexing
    for record in data:
        mmsi = record["mmsi"]
        lat, lon = record["lat"], record["lon"]
        h3_index = h3.latlng_to_cell(lat, lon, 8)
        
        vessel_entry = {
            "mmsi": mmsi,
            "lat": lat,
            "lon": lon,
            "heading": record["heading"],
            "speed": record["speed"],
            "h3": h3_index,
            "status": "NORMAL",
            "visible": True
        }
        state.vessels[mmsi] = vessel_entry
        batch_vessels.append(vessel_entry)

    # 2. Anomaly Detection (Isolation Forest)
    if len(state.vessels) >= 3:
        try:
            df = pd.DataFrame(state.vessels.values())
            X = df[['speed', 'heading']] 
            state.model.fit(X)
            df['score'] = state.model.decision_function(X)
            
            for idx, row in df.iterrows():
                if row['score'] < -0.05:
                    state.vessels[row['mmsi']]['status'] = "ANOMALY"
                    if state.tick % 5 == 0: 
                        add_alert("WARNING", f"[ISOLATION FOREST] Anomalous Behavior: {row['mmsi']}")
        except:
            pass

    # 3. Rendezvous Detection (H3 Proximity)
    h3_map = {}
    for mmsi, v in state.vessels.items():
        h3_hex = v['h3']
        if h3_hex in h3_map:
            v2 = h3_map[h3_hex]
            # Speed < 0.05 for "stationary" rendezvous
            if v['speed'] < 0.05 and v2['speed'] < 0.05:
                add_alert("WARNING", f"[RENDEZVOUS] Proximity match in hex {h3_hex} ({mmsi} & {v2['mmsi']})")
        h3_map[h3_hex] = v

    state.active_count = len([v for v in state.vessels.values() if v['visible']])
    state.anomaly_count = len([v for v in state.vessels.values() if v['status'] == "ANOMALY"])

async def simulation_loop():
    while True:
        await asyncio.sleep(1)
        state.tick += 1
        
        # 1. AIS File Observer
        ais_files = glob.glob(os.path.join(AIS_DIR, "ais_*.jsonl"))
        new_ais = [f for f in ais_files if f not in state.processed_files]
        if new_ais:
            latest_file = max(new_ais, key=os.path.getctime)
            try:
                with open(latest_file, 'r') as f:
                    data = [json.loads(line) for line in f]
                await process_ais_data(data)
                state.processed_files.add(latest_file)
            except Exception as e:
                print(f"Error AIS: {e}")

        # 2. SAR File Observer
        sar_files = glob.glob(os.path.join(SAR_DIR, "sar_*.jsonl"))
        new_sar = [f for f in sar_files if f not in state.processed_sar_files]
        if new_sar:
            latest_file = max(new_sar, key=os.path.getctime)
            try:
                with open(latest_file, 'r') as f:
                    data = [json.loads(line) for line in f]
                await process_sar_data(data)
                state.processed_sar_files.add(latest_file)
            except Exception as e:
                print(f"Error SAR: {e}")

        payload = {
            "tick": state.tick,
            "stats": {"active": state.active_count, "anomaly": state.anomaly_count, "dark": state.dark_count},
            "vessels": list(state.vessels.values()),
            "alerts": state.alerts
        }
        await manager.broadcast(payload)

# Authenticated WebSocket Endpoint
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket, token: Optional[str] = Query(None)):
    if token != "maritime_secure_2026":
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
        return
        
    await manager.connect(websocket)
    try:
        await websocket.send_json({
            "tick": state.tick,
            "stats": {"active": state.active_count, "anomaly": state.anomaly_count, "dark": state.dark_count},
            "vessels": list(state.vessels.values()),
            "alerts": state.alerts
        })
        while True:
            _ = await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)

@app.on_event("startup")
async def startup_event():
    init_db()
    state.alerts = load_recent_alerts()
    add_alert("INFO", "SYSTEM: Real-time AIS Stream processing started.")
    asyncio.create_task(simulation_loop())

app.mount("/", StaticFiles(directory="frontend", html=True), name="frontend")
