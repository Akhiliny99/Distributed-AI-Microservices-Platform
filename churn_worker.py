"""
Churn Prediction Worker -- an independent process that consumes churn jobs
from the `jobs:churn` Redis Stream, scores them with a scikit-learn model,
and writes the result back. This is the distributed-deployment counterpart
of the Customer Churn Predictor project on the CV, run as its own service
rather than a single Streamlit script.

Run:
    python -m workers.churn_worker
"""
import json
import socket
import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler

from config import CHURN_STREAM
from shared.queue import (
    get_redis_client, ensure_consumer_group, consume_stream,
    ack_message, mark_processing, mark_done, mark_failed,
)

CONTRACT_ENCODING = {"month-to-month": 0, "one-year": 1, "two-year": 2}


def _make_features(payload: dict) -> np.ndarray:
    return np.array([[
        payload["tenure_months"],
        payload["monthly_charges"],
        CONTRACT_ENCODING[payload["contract_type"]],
        int(payload["has_tech_support"]),
    ]])


def train_toy_model(n_samples: int = 2000, seed: int = 42):
    """
    Trains a small Logistic Regression on synthetic-but-plausible data:
    shorter tenure, higher monthly charges, month-to-month contracts, and no
    tech support all push churn probability up -- mirroring real telecom
    churn drivers, same as the SMOTE-balanced churn project on the CV.
    A real deployment would load a persisted model artifact instead.
    """
    rng = np.random.default_rng(seed)
    tenure = rng.integers(0, 72, n_samples)
    charges = rng.uniform(20, 120, n_samples)
    contract = rng.integers(0, 3, n_samples)
    tech_support = rng.integers(0, 2, n_samples)

    churn_score = (
        -0.05 * tenure
        + 0.03 * charges
        - 1.2 * contract
        - 0.8 * tech_support
        + rng.normal(0, 1.5, n_samples)
    )
    churn = (churn_score > np.median(churn_score)).astype(int)

    X = np.column_stack([tenure, charges, contract, tech_support])
    scaler = StandardScaler().fit(X)
    model = LogisticRegression().fit(scaler.transform(X), churn)
    return model, scaler


def predict_churn(model, scaler, payload: dict) -> dict:
    X = _make_features(payload)
    X_scaled = scaler.transform(X)
    probability = float(model.predict_proba(X_scaled)[0][1])
    return {
        "churn_probability": round(probability, 4),
        "risk_level": "high" if probability > 0.6 else "medium" if probability > 0.35 else "low",
    }


def run_worker():
    print("Training churn model on startup...")
    model, scaler = train_toy_model()
    print("Model ready. Listening for churn jobs...")

    client = get_redis_client()
    ensure_consumer_group(client, CHURN_STREAM)
    consumer_name = f"churn-worker-{socket.gethostname()}"

    while True:
        messages = consume_stream(client, CHURN_STREAM, consumer_name)
        for message_id, fields in messages:
            job_id = fields["job_id"]
            try:
                mark_processing(client, job_id)
                payload = json.loads(fields["payload"])
                result = predict_churn(model, scaler, payload)
                mark_done(client, job_id, result)
                print(f"[{job_id}] churn_probability={result['churn_probability']}")
            except Exception as e:
                mark_failed(client, job_id, str(e))
                print(f"[{job_id}] FAILED: {e}")
            finally:
                ack_message(client, CHURN_STREAM, message_id)


if __name__ == "__main__":
    run_worker()
