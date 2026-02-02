import asyncio
import httpx
import time

BASE_URL = "http://127.0.0.1:8000"

async def test_stream():
    call_id = f"test_call_{int(time.time())}"
    print(f"--- 1. Starting Stream for {call_id} ---")
    
    async with httpx.AsyncClient() as client:
        # Packet 0
        payload_0 = {"sequence": 0, "data": "Hello", "timestamp": time.time()}
        r = await client.post(f"{BASE_URL}/v1/call/stream/{call_id}", json=payload_0)
        print(f"Packet 0: {r.status_code} {r.json()}")

        # Packet 2 (Out of order! Should warn but accept)
        payload_2 = {"sequence": 2, "data": "how are", "timestamp": time.time()}
        r = await client.post(f"{BASE_URL}/v1/call/stream/{call_id}", json=payload_2)
        print(f"Packet 2 (Skipped 1): {r.status_code} {r.json()}")

        # Packet 1 (Late arrival)
        payload_1 = {"sequence": 1, "data": "world", "timestamp": time.time()}
        r = await client.post(f"{BASE_URL}/v1/call/stream/{call_id}", json=payload_1)
        print(f"Packet 1 (Late): {r.status_code} {r.json()}")

        # End Call
        print(f"--- 2. Ending Call {call_id} ---")
        r = await client.post(f"{BASE_URL}/v1/call/stream/{call_id}/end")
        print(f"End Call: {r.status_code} {r.json()}")

        # Poll for completion
        print(f"--- 3. Polling for AI Result (Expect ~2-5s delay) ---")
        for i in range(10):
            await asyncio.sleep(1)
            r = await client.get(f"{BASE_URL}/v1/call/{call_id}")
            data = r.json()
            status = data.get("status")
            print(f"Poll {i+1}: Status = {status}")
            if status in ["COMPLETED", "FAILED"]:
                print(f"FINAL RESULT: {data}")
                break


if __name__ == "__main__":
    try:
        asyncio.run(test_stream())
    except Exception as e:
        print(f"Test failed: {e}")
