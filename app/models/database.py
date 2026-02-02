import enum
from sqlalchemy import Column, String, Integer, Float, ForeignKey, Enum, Text, DateTime
from sqlalchemy.orm import relationship
from sqlalchemy.sql import func
from app.core.database import Base

class CallStatus(str, enum.Enum):
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"
    PROCESSING_AI = "PROCESSING_AI"
    FAILED = "FAILED"
    ARCHIVED = "ARCHIVED"

class Call(Base):
    __tablename__ = "calls"

    id = Column(String, primary_key=True, index=True) # call_id from API
    status = Column(Enum(CallStatus), default=CallStatus.IN_PROGRESS)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(DateTime(timezone=True), onupdate=func.now())
    
    # Validation Tracking
    last_sequence_id = Column(Integer, default=-1) # To check order, starts at -1 so 0 is first

    # AI Results
    transcription = Column(Text, nullable=True)
    sentiment = Column(String, nullable=True)

    # Relationships
    packets = relationship("CallPacket", back_populates="call", cascade="all, delete-orphan")

class CallPacket(Base):
    __tablename__ = "call_packets"

    id = Column(Integer, primary_key=True, index=True)
    call_id = Column(String, ForeignKey("calls.id"), index=True)
    sequence = Column(Integer)
    data = Column(Text)
    timestamp = Column(Float)
    
    call = relationship("Call", back_populates="packets")
