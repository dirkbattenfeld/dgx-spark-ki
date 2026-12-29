import time
import uuid
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field


class DispatcherJob(BaseModel):
    service_id: str
    endpoint: str
    payload: Dict[str, Any] = Field(default_factory=dict)
    trace_id: Optional[str] = None


class JobEnvelope(BaseModel):
    job_id: str = Field(default_factory=lambda: uuid.uuid4().hex[:8])
    status: str = "queued"
    created_at: float = Field(default_factory=time.time)
    job_def: DispatcherJob
    rerouted_from: Optional[str] = None


class OpenAIPrompt(BaseModel):
    model: str
    messages: List[Dict[str, str]]
    temperature: Optional[float] = 0.7
    max_tokens: Optional[int] = 1024
    stream: Optional[bool] = False
