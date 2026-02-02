import asyncio
import httpx
import time
import websockets
import json

BASE_URL = "http://127.0.0.1:8000"
WS_URL = "ws://127.0.0.1:8000"

async def test_websocket():
    call_id = f"ws_call_{int(time.time())}"
    print(f"--- 1. Starting Stream for {call_id} ---")
    
    # 1. Start Stream
    async with httpx.AsyncClient() as client:
        await client.post(f"{BASE_URL}/v1/call/stream/{call_id}", json={"sequence": 0, "data": "WS Test", "timestamp": time.time()})

    # 2. Connect Websocket
    print("--- 2. Connecting to WebSocket ---")
    async with websockets.connect(f"{WS_URL}/v1/ws/call/{call_id}") as websocket:
        print("Connected!")
        
        # 3. End Call to trigger background work
        async with httpx.AsyncClient() as client:
            await client.post(f"{BASE_URL}/v1/call/stream/{call_id}/end")
        
        print("--- 3. Waiting for WS Message ---")
        try:
            message = await asyncio.wait_for(websocket.recv(), timeout=10)
            data = json.loads(message)
            print(f"WS RECEIVED: {data}")
            if data["status"] == "COMPLETED":
                print("SUCCESS: Websocket received completion!")
        except Exception as e:
            print(f"WS Failed/Timeout: {e}")

if __name__ == "__main__":
    asyncio.run(test_websocket())
