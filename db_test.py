import asyncio
from sqlalchemy import text
from app.core.database import engine

async def test_connection():
    try:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        print("CONNECTION_SUCCESS")
    except Exception as e:
        print(f"CONNECTION_FAILED: {e}")

if __name__ == "__main__":
    asyncio.run(test_connection())
