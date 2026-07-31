"""
Simple test client: submits one churn job and one forecast job to the
gateway, then polls until both complete. Useful for a quick end-to-end
smoke test without needing curl.

Usage:
    python test_client.py
"""
import time
import httpx

GATEWAY_URL = "http://localhost:8000"


def poll_until_done(job_id: str, timeout_s: int = 30) -> dict:
    start = time.time()
    while time.time() - start < timeout_s:
        resp = httpx.get(f"{GATEWAY_URL}/jobs/{job_id}")
        resp.raise_for_status()
        status = resp.json()
        if status["status"] in ("done", "failed"):
            return status
        time.sleep(0.5)
    raise TimeoutError(f"Job {job_id} did not complete within {timeout_s}s")


def test_churn():
    print("Submitting churn job...")
    resp = httpx.post(f"{GATEWAY_URL}/jobs/churn", json={
        "tenure_months": 3,
        "monthly_charges": 95.5,
        "contract_type": "month-to-month",
        "has_tech_support": False,
    })
    resp.raise_for_status()
    job_id = resp.json()["job_id"]
    print(f"  job_id={job_id}, polling...")
    result = poll_until_done(job_id)
    print(f"  Result: {result}\n")


def test_forecast():
    print("Submitting forecast job...")
    history = [100, 110, 105, 120, 130, 125, 140, 150, 145, 160]
    resp = httpx.post(f"{GATEWAY_URL}/jobs/forecast", json={
        "history": history,
        "periods_ahead": 5,
    })
    resp.raise_for_status()
    job_id = resp.json()["job_id"]
    print(f"  job_id={job_id}, polling...")
    result = poll_until_done(job_id)
    print(f"  Result: {result}\n")


if __name__ == "__main__":
    test_churn()
    test_forecast()
