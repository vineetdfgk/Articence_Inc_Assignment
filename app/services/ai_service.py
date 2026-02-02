import asyncio
import random
import logging
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

logger = logging.getLogger("uvicorn")

class AIServiceUnavailable(Exception):
    pass

class AIService:
    @staticmethod
    @retry(
        retry=retry_if_exception_type(AIServiceUnavailable),
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        reraise=True
    )
    async def transcribe_audio(call_id: str, audio_content: str):
        """
        Simulates an external AI service.
        - 1-3s latency
        - 25% failure rate (503 Service Unavailable)
        """
        delay = random.uniform(1.0, 3.0)
        await asyncio.sleep(delay)

        if random.random() < 0.25:
            logger.warning(f"AI Service 503 for {call_id} (Simulated)")
            raise AIServiceUnavailable("503 Service Unavailable")
        
        # Success
        return {
            "transcription": f"Transcription for {call_id}: {audio_content[:50]}...",
            "sentiment": random.choice(["POSITIVE", "NEUTRAL", "NEGATIVE"])
        }
