from pydantic import BaseModel
from typing import Any, Optional, Literal


class ChurnJobInput(BaseModel):
    tenure_months: int
    monthly_charges: float
    contract_type: Literal["month-to-month", "one-year", "two-year"]
    has_tech_support: bool


class ForecastJobInput(BaseModel):
    history: list[float]  # past observed values, oldest first
    periods_ahead: int = 7


class JobStatus(BaseModel):
    job_id: str
    status: Literal["queued", "processing", "done", "failed"]
    result: Optional[Any] = None
    error: Optional[str] = None
