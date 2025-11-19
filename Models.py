from pydantic import BaseModel, Field
from typing import List, Optional
from datetime import datetime
import uuid


class AnonimizationFile(BaseModel):
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    originalName: str
    size: int = 0


class AnonimizationDbModel(BaseModel):
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    partitionId: str
    name: str
    userId: str
    dateRequested: datetime
    dateCompleted: Optional[datetime] = None
    success: bool = False
    inputFiles: List[AnonimizationFile] = []
    outputFiles: List[AnonimizationFile] = []
    errorFiles: List[AnonimizationFile] = []
    status: str