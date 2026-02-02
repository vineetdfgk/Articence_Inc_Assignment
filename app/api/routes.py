import logging
from fastapi import APIRouter, Depends, BackgroundTasks, status, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from app.core.database import get_db
from app.models.database import Call, CallPacket, CallStatus
from app.schemas import CallPacketInput

router = APIRouter()
logger = logging.getLogger("uvicorn")

async def process_packet(call_id: str, packet: CallPacketInput, db: AsyncSession):
    """
    Background task to process the packet and update state.
    """
    try:
        # 1. Fetch or Create Call
        result = await db.execute(select(Call).where(Call.id == call_id))
        call = result.scalars().first()

        if not call:
            call = Call(id=call_id, status=CallStatus.IN_PROGRESS, last_sequence_id=-1)
            db.add(call)
            await db.flush() # Flush to get it into session

        # 2. Sequence Validation
        expected_sequence = call.last_sequence_id + 1
        if packet.sequence != expected_sequence:
            logger.warning(
                f"Packet OOO (Out of Order) for Call {call_id}. "
                f"Expected {expected_sequence}, Got {packet.sequence}"
            )
            # Requirements say: "log a warning, but do not block... return 202"
            # We still save it.
        
        # 3. Save Packet
        new_packet = CallPacket(
            call_id=call_id,
            sequence=packet.sequence,
            data=packet.data,
            timestamp=packet.timestamp
        )
        db.add(new_packet)

        # 4. Update last_sequence regardless of order (simplest approach for now, 
        # or should we only update if it's strictly greater? 
        # Usually stream consumers simpler to just track what we saw).
        # But if packet 5 comes before 4, expected is 4. If we update to 5, then 4 comes, we warn again.
        # Let's simple max update to ensure we track "latest seen".
        if packet.sequence > call.last_sequence_id:
            call.last_sequence_id = packet.sequence

        await db.commit()
        
    except Exception as e:
        logger.error(f"Error processing packet for {call_id}: {e}")
        # In background task, if unexpected error, we verify db rollback?
        # create_async_engine handles this but good to ensure transaction safety.
        await db.rollback()


@router.post("/call/stream/{call_id}", status_code=status.HTTP_202_ACCEPTED)
async def ingest_audio_stream(
    call_id: str, 
    packet: CallPacketInput, 
    background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_db)
):
    """
    Receives audio metadata packets.
    Returns 202 Accepted immediately.
    """
    # We add the DB processing to background tasks to ensure < 50ms response.
    # Note: Passing the 'db' session to background task can be tricky in Async.
    # The session might close before task runs if not handled carefully.
    # However, BackgroundTasks in FastAPI run AFTER response is sent but BEFORE middleware closes response?
    # Actually, Dependency injection session usually closes after request logic.
    # BETTER PATTERN: Read data needed, then trigger task that creates its OWN session 
    # OR await the fast insert immediately if it's very fast.
    # 
    # The requirement says "Data Ingestion" and "The Twist: ... 202 Accepted < 50ms".
    # Async DB insert is usually < 5-10ms. We can do it inline.
    # The "Background processing" in requirements C refers to AI Transcription.
    # For Part A, inline async insert is likely fast enough and safer for data integrity.
    # Let's try INLINE first. If too slow, we move to background.
    
    # 1. Fetch Call (Fast select)
    # 1. Fetch or Create Call (Safe Upsert)
    from sqlalchemy.dialects.postgresql import insert as pg_insert
    
    # Attempt to insert, do nothing if exists
    insert_stmt = pg_insert(Call).values(
        id=call_id, 
        status=CallStatus.IN_PROGRESS, 
        last_sequence_id=-1
    ).on_conflict_do_nothing(index_elements=['id'])
    
    await db.execute(insert_stmt)
    
    # Now fetch - it guarantees to exist (either just inserted or already there)
    result = await db.execute(select(Call).where(Call.id == call_id))
    call = result.scalars().first()
    
    # We don't need manual check 'if not call' anymore because we know it exists.
    # But wait, if flush was implicit? execute() runs it. 
    # If insert happened, we are good.
    # Note: We need to ensure packet logic uses this 'call' object.

    # 2. Validation
    expected_seq = call.last_sequence_id + 1
    if packet.sequence != expected_seq:
        logger.warning(
            f"OOO_PACKET call_id={call_id} | exp={expected_seq} | got={packet.sequence}"
        )
    
    # 3. Insert Packet
    new_packet = CallPacket(
        call_id=call_id,
        sequence=packet.sequence,
        data=packet.data,
        timestamp=packet.timestamp
    )
    db.add(new_packet)
    
    # Update sequence
    # If we want to be strict about "latest handled":
    if packet.sequence > call.last_sequence_id:
        call.last_sequence_id = packet.sequence
        
    await db.commit()
    return {"status": "received"}

from app.services.orchestrator import orchestrate_processing
from app.models.database import CallStatus

@router.post("/call/stream/{call_id}/end", status_code=status.HTTP_202_ACCEPTED)
async def end_call(
    call_id: str,
    background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_db)
):
    """
    Marks call as COMPLETED (roughly) and triggers AI orchestration in background.
    """
    # Check if call exists
    result = await db.execute(select(Call).where(Call.id == call_id))
    call = result.scalars().first()
    
    if not call:
        raise HTTPException(status_code=404, detail="Call not found")
        
    # Trigger background work
    # Note: orchestrate_processing creates its own session, so passing 'db' is irrelevant 
    # but the signature might need adjustment or we just pass call_id.
    # Our orchestrator function defined above takes (call_id, db).
    # But wait, inside orchestrator I decided to use AsyncSessionLocal() to be safe.
    # So I should remove the 'db' param from orchestrate_processing signature or ignore it.
    
    background_tasks.add_task(orchestrate_processing, call_id, None)
    
    return {"status": "processing_started"}

@router.get("/call/{call_id}")
async def get_call_status(call_id: str, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(Call).where(Call.id == call_id))
    call = result.scalars().first()
    if not call:
        raise HTTPException(status_code=404, detail="Call not found")
    
    return {
        "id": call.id,
        "status": call.status,
        "transcription": call.transcription,
        "sentiment": call.sentiment
    }

from fastapi import WebSocket, WebSocketDisconnect
from app.core.websockets import manager

@router.websocket("/ws/call/{call_id}")
async def websocket_endpoint(websocket: WebSocket, call_id: str):
    await manager.connect(websocket, call_id)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket, call_id)
