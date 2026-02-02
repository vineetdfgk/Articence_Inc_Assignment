import pytest
import asyncio
from httpx import AsyncClient, ASGITransport
from app.main import app

# We need to run the server or mock it.
# With AsyncClient(transport=ASGITransport(app=app)), we test the app directly without running uvicorn.

@pytest.mark.asyncio
async def test_ingestion_flow():
    """
    Tests:
    1. Ingestion of packets (including OOO)
    2. End Call triggering background task
    3. Polling status
    """
    call_id = "pytest_call_1"
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        # Packet 0
        r = await ac.post(f"/v1/call/stream/{call_id}", json={"sequence": 0, "data": "Hello", "timestamp": 123.0})
        assert r.status_code == 202, f"Failed Packet 0: {r.text}"
        
        # Packet 2 (OOO)
        r = await ac.post(f"/v1/call/stream/{call_id}", json={"sequence": 2, "data": "World", "timestamp": 124.0})
        assert r.status_code == 202
        
        # Packet 1 (Late)
        r = await ac.post(f"/v1/call/stream/{call_id}", json={"sequence": 1, "data": "Pytest", "timestamp": 123.5})
        assert r.status_code == 202

        # Verify DB state (via GET)
        r = await ac.get(f"/v1/call/{call_id}")
        assert r.status_code == 200
        data = r.json()
        assert data["id"] == call_id
        assert data["status"] == "IN_PROGRESS"

        # End Call
        r = await ac.post(f"/v1/call/stream/{call_id}/end")
        assert r.status_code == 202

        # Poll for completion (Wait max 10s)
        for _ in range(20):
            await asyncio.sleep(0.5)
            r = await ac.get(f"/v1/call/{call_id}")
            if r.json()["status"] in ["COMPLETED", "FAILED"]:
                break
        
        final_status = r.json()["status"]
        assert final_status in ["COMPLETED", "FAILED"]

@pytest.mark.asyncio
async def test_race_condition():
    """
    Simulate race condition on Call Creation.
    """
    call_id = "pytest_race_1"
    
    async def send_req(ac):
        return await ac.post(f"/v1/call/stream/{call_id}", json={"sequence": 0, "data": "Race", "timestamp": 123.0})

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        # Fire 5 requests concurrently using gather
        # Note: In standard pytest-asyncio, running concurrent requests on ONE shared app instance 
        # might be serialized by the TestClient/AsyncClient lock if not careful, 
        # but AsyncClient should handle concurrency if we use gather.
        
        tasks = [send_req(ac) for _ in range(5)]
        responses = await asyncio.gather(*tasks)
        
        # All should be 202
        for r in responses:
            assert r.status_code == 202, f"Failed with {r.status_code}: {r.text}"
