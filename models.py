from pydantic import BaseModel, ConfigDict
from enum import Enum
from datetime import datetime
from typing import Optional, List


class AnalysisStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


class AnalysisRequest(BaseModel):
    dataset_id: str
    params: dict = {}
    download_files: bool = False
    file_url: Optional[str] = None


class AnalysisResult(BaseModel):
    task_id: str
    status: AnalysisStatus
    created_at: datetime
    updated_at: datetime
    progress: float = 0.0
    steps: List[str] = []
    result: Optional[dict] = None
    error: Optional[str] = None

    model_config = ConfigDict(
        json_encoders={
            datetime: lambda v: v.isoformat()
        }
    )
