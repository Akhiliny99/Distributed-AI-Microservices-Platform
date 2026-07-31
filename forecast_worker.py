"""
Forecasting Worker -- an independent process that consumes time-series
forecast jobs from the `jobs:forecast` Redis Stream and returns predictions
using Holt's linear trend exponential smoothing. Distributed-deployment
counterpart of the Sales Time-Series Forecasting API project on the CV.

Run:
    python -m workers.forecast_worker
"""
import json
import socket
import numpy as np
from statsmodels.tsa.holtwinters import Holt

from config import FORECAST_STREAM
from shared.queue import (
    get_redis_client, ensure_consumer_group, consume_stream,
    ack_message, mark_processing, mark_done, mark_failed,
)


def forecast(history: list[float], periods_ahead: int) -> dict:
    series = np.array(history, dtype=float)

    if len(series) < 4:
        # Too little history for a trend model -- fall back to naive last-value carry-forward
        last_value = float(series[-1]) if len(series) else 0.0
        predictions = [last_value] * periods_ahead
        method = "naive_last_value"
    else:
        model = Holt(series, initialization_method="estimated").fit()
        predictions = model.forecast(periods_ahead).tolist()
        method = "holt_linear_trend"

    return {
        "predictions": [round(p, 4) for p in predictions],
        "periods_ahead": periods_ahead,
        "method": method,
    }


def run_worker():
    print("Forecast worker ready. Listening for forecast jobs...")
    client = get_redis_client()
    ensure_consumer_group(client, FORECAST_STREAM)
    consumer_name = f"forecast-worker-{socket.gethostname()}"

    while True:
        messages = consume_stream(client, FORECAST_STREAM, consumer_name)
        for message_id, fields in messages:
            job_id = fields["job_id"]
            try:
                mark_processing(client, job_id)
                payload = json.loads(fields["payload"])
                result = forecast(payload["history"], payload.get("periods_ahead", 7))
                mark_done(client, job_id, result)
                print(f"[{job_id}] forecast produced ({result['method']})")
            except Exception as e:
                mark_failed(client, job_id, str(e))
                print(f"[{job_id}] FAILED: {e}")
            finally:
                ack_message(client, FORECAST_STREAM, message_id)


if __name__ == "__main__":
    run_worker()
