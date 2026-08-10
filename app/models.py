from typing import Any, Optional

from pydantic import BaseModel


class JobCreate(BaseModel):
    task: str
    args: dict[str, Any] = {}
    max_attempts: int = 5


class JobStatus(BaseModel):
    id: str
    task: str
    args: dict[str, Any]
    status: str
    attempts: int
    max_attempts: int
    created_at: float
    updated_at: float
    result: Optional[str] = None
    error: Optional[str] = None
