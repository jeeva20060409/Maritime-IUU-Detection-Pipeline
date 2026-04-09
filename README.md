# ⚓ Maritime Activity Analysis Pipeline (IUU Detection)

A high-performance, real-time tracking and anomaly detection dashboard designed for monitoring nation's Exclusive Economic Zones (EEZ). This system integrates AIS and SAR data streams to establish behavioral baselines and detect illegal maritime activities.

![Dashboard Preview](https://via.placeholder.com/1000x500/0b0e14/00f2ff?text=Maritime+Tracking+Command+Center)

## 🚀 Key Features

*   **Real-time AIS Data Processing**: Streaming ingestion of Automated Identification System data.
*   **H3 Geospatial Indexing**: Uses Uber's H3 library for high-performance spatio-temporal proximity analysis.
*   **Isolation Forest Anomaly Detection**: Unsupervised ML scoring of vessel trajectories to identify erratic behavior.
*   **SAR vs AIS Cross-Referencing**: Identifies "Dark Ships" by cross-referencing physical SAR observations with digital AIS signals.
*   **Rendezvous Detection**: Automatic alerts for suspicious vessel-to-vessel meetings in the open sea.
*   **Secure Command Center**: WebSocket-enabled, authenticated dashboard with a sleek neon dark-mode UI.

## 🏗️ Architecture

```mermaid
graph TD
    A[AIS Simulator] -->|Data Stream| C[FastAPI Backend]
    B[SAR Batch Processor] -->|Data Stream| C
    C -->|H3 Indexing| D[Spatial Engine]
    C -->|Isolation Forest| E[ML Engine]
    D -->|Alerts| F[SQLite / Persistence]
    E -->|Alerts| F
    C -->|WebSockets| G[Live Frontend Dashboard]
```

## 🛠️ Tech Stack

- **Backend**: Python, FastAPI, Uvicorn
- **ML/Big Data**: Scikit-Learn (Isolation Forest), Pandas, H3 Geospatial
- **Frontend**: Vanilla JS, Leaflet.js (Mapping), CSS3 (Neon-Cyberpunk Aesthetic)
- **Persistence**: SQLite3

## 🚦 Getting Started

### Prerequisites
- Python 3.14+
- `pip install fastapi uvicorn h3 scikit-learn pandas`

### Running the Project
The project comes with a unified startup script:

```powershell
./run_dev.bat
```

Visit the dashboard at: **[http://localhost:8000/](http://localhost:8000/)**

## 📂 Project Structure

- `main.py`: Core FastAPI backend and real-time processing loop.
- `data_generator.py`: Synthetic AIS/SAR data stream engine.
- `anomaly_detector.py`: ML logic and local/Spark anomaly scoring.
- `frontend/`: Dashboard UI (HTML/CSS/JS).
- `data/`: Real-time stream buffers (.jsonl).

---
*Developed for Advanced Maritime Surveillance and IUU Detection.*
