import asyncio
import httpx
import time

BASE_URL = "http://127.0.0.1:8000"

async def send_packet(client, call_id, seq):
    return await client.post(
        f"{BASE_URL}/v1/call/stream/{call_id}",
        json={"sequence": seq, "data": "Race", "timestamp": time.time()}
    )

async def test_race():
    call_id = f"race_call_{int(time.time())}"
    print(f"--- Testing Race Condition for {call_id} ---")
    
    async with httpx.AsyncClient() as client:
        # Fire 5 requests for Seq 0 simultaneously
        tasks = [send_packet(client, call_id, 0) for _ in range(5)]
        responses = await asyncio.gather(*tasks)
        
        status_codes = [r.status_code for r in responses]
        print(f"Status Codes: {status_codes}")
        
        # Check DB
        # We can't check DB directly easily without DB lib, check via API get
        # But we haven't implemented get packet count.
        # We can deduce from logs or if we implement GET /call/{id}/packets
        
        # Verify call exists
        r = await client.get(f"{BASE_URL}/v1/call/{call_id}")
        if r.status_code == 200:
            print("Call created successfully.")
        else:
            print(f"Call missing? {r.status_code}")

if __name__ == "__main__":
    asyncio.run(test_race())
