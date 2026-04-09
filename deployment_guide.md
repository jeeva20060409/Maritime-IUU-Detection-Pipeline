# 🚢 Deployment Guide

Since this project uses a Python (FastAPI) backend, it cannot be hosted on static platforms like GitHub Pages. Below are the recommended paths for making your dashboard live on the internet.

## Option A: Railway (Recommended for Ease of Use)

1.  **Create Account**: Sign up at [Railway.app](https://railway.app/).
2.  **Connect Repo**: Create a "New Project" and connect your GitHub repository.
3.  **Variables**: Add your environment variables (if any).
4.  **Start Command**: Railway will auto-detect the project, but ensure your **Start Command** is:
    ```bash
    uvicorn main:app --host 0.0.0.0 --port $PORT
    ```
5.  **Data Generation**: To run the data generator alongside the server in a single service, you may need to update `main.py` to trigger the generator as a background task.

## Option B: Render (Reliable Free Tier)

1.  **Create Account**: Sign up at [Render.com](https://render.com/).
2.  **New Web Service**: Choose "Web Service" and connect your GitHub repository.
3.  **Runtime**: Select `Python 3`.
4.  **Build Command**: 
    ```bash
    pip install -r requirements.txt
    ```
5.  **Start Command**:
    ```bash
    uvicorn main:app --host 0.0.0.0 --port $PORT
    ```

## ⚠️ Important Note on Data

The current project uses a local `.jsonl` file system for streaming. 
- **Cloud Containers**: On platforms like Render or Railway, the file system is "ephemeral" (reset on every restart). 
- **Recommendation**: For a production system, consider switching the `data/` file logic to a cloud storage buckset (AWS S3, Google Cloud Storage) or a live message broker like **Redis** or **Kafka**.

---

## Final Project Requirements
Before deploying, make sure you have a `requirements.txt` file in your root:
```text
fastapi
uvicorn
h3
scikit-learn
pandas
```
