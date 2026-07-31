"""
Gateway Service -- the single entry point clients talk to. Doesn't run any
ML itself; it validates input, pushes a job onto the appropriate Redis
Stream, and returns a job_id immediately (fire-and-forget). Clients poll
/jobs/{job_id} for the result, which a worker service fills in asynchronously.

Run:
    uvicorn gateway.main:app --port 8000
"""
from fastapi import FastAPI, HTTPException

from config import CHURN_STREAM, FORECAST_STREAM
from shared.schemas import ChurnJobInput, ForecastJobInput, JobStatus
from shared.queue import get_redis_client, submit_job, get_job_status

app = FastAPI(title="AI Microservices Gateway")
redis_client = get_redis_client()


@app.get("/health")
def health():
    return {"status": "ok", "service": "gateway"}


@app.post("/jobs/churn", response_model=JobStatus)
def submit_churn_job(input: ChurnJobInput):
    job_id = submit_job(redis_client, CHURN_STREAM, input.model_dump())
    return JobStatus(job_id=job_id, status="queued")


@app.post("/jobs/forecast", response_model=JobStatus)
def submit_forecast_job(input: ForecastJobInput):
    job_id = submit_job(redis_client, FORECAST_STREAM, input.model_dump())
    return JobStatus(job_id=job_id, status="queued")


@app.get("/jobs/{job_id}", response_model=JobStatus)
def get_job(job_id: str):
    status = get_job_status(redis_client, job_id)
    if status is None:
        raise HTTPException(status_code=404, detail="Job not found (may have expired)")
    return JobStatus(**status)


if __name__ == "__main__":
    import uvicorn
    from config import GATEWAY_PORT
    uvicorn.run(app, host="0.0.0.0", port=GATEWAY_PORT)
