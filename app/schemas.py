from pydantic import BaseModel, Field
from typing import List, Optional

class CallPacketInput(BaseModel):
    sequence: int = Field(..., description="Sequence number of the packet, starts at 0")
    data: str = Field(..., description="The audio metadata content")
    timestamp: float = Field(..., description="Timestamp of the packet")

class CallPacketResponse(BaseModel):
    status: str
    processed: bool
