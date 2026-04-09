import asyncio
import websockets
import json

async def test_ws():
    uri = "ws://localhost:8000/ws?token=maritime_secure_2026"
    try:
        async with websockets.connect(uri) as websocket:
            print("Connected!")
            response = await websocket.recv()
            print("Received:", response)
    except Exception as e:
        print("Error:", e)

asyncio.run(test_ws())
