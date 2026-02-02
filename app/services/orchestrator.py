import logging
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from app.models.database import Call, CallPacket, CallStatus
from app.services.ai_service import AIService
from app.core.database import AsyncSessionLocal

logger = logging.getLogger("uvicorn")

async def orchestrate_processing(call_id: str, db: AsyncSession):
    """
    1. Fetch all packets.
    2. Assembly audio (concatenate data).
    3. Call AI Service (with retries).
    4. Save results.
    5. Update State.
    """
    logger.info(f"Starting orchestration for {call_id}...")
    
    # 1. Update state to PROCESSING_AI
    # We need a new session if this is running in background and original is closed?
    # Usually better to manage session lifecycle within the task wrapper if strictly background.
    # passed 'db' might be closed. Let's rely on caller or create new.
    # Safe pattern: Create new session for background work.
    
    async with AsyncSessionLocal() as session:
        try:
            result = await session.execute(select(Call).where(Call.id == call_id))
            call = result.scalars().first()
            
            if not call:
                logger.error(f"Call {call_id} not found for processing")
                return

            call.status = CallStatus.PROCESSING_AI
            await session.commit()

            # 2. Assemble Data
            # (Ordered by sequence)
            packets_res = await session.execute(
                select(CallPacket).where(CallPacket.call_id == call_id).order_by(CallPacket.sequence)
            )
            packets = packets_res.scalars().all()
            full_text = " ".join([p.data for p in packets])

            # 3. Call AI (This handles retries internally via Tenacity)
            try:
                ai_result = await AIService.transcribe_audio(call_id, full_text)
                
                # 4. Save Results
                call.transcription = ai_result["transcription"]
                call.sentiment = ai_result["sentiment"]
                call.status = CallStatus.COMPLETED
                logger.info(f"Call {call_id} processed successfully: {ai_result['sentiment']}")
                
                # WS Update
                from app.core.websockets import manager
                await manager.broadcast(call_id, {
                    "call_id": call_id,
                    "status": CallStatus.COMPLETED,
                    "transcription": call.transcription,
                    "sentiment": call.sentiment
                })

            except Exception as e:
                logger.error(f"AI Processing Failed for {call_id} after retries: {e}")
                call.status = CallStatus.FAILED
                # WS Update
                from app.core.websockets import manager
                await manager.broadcast(call_id, {
                    "call_id": call_id,
                    "status": CallStatus.FAILED,
                    "error": str(e)
                })
            
            await session.commit()

        except Exception as e:
            logger.error(f"Orchestrator error for {call_id}: {e}")
