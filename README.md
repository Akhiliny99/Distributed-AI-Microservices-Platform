# Distributed AI Microservices Platform

Two of the models already on the CV (churn prediction, time-series
forecasting) redeployed as **independent, distributed services** connected
by a **Redis Streams message queue** instead of one monolithic script —
this is what converts "trained a model, ran it in Streamlit" into an actual
distributed, production-shaped system.

## Architecture

```
Client
  |
  v
Gateway (FastAPI, port 8000)
  |  validates request, XADD to a Redis Stream, returns job_id immediately
  v
Redis Streams  --  jobs:churn  |  jobs:forecast
  |                      |
  v                      v
Churn Worker         Forecast Worker
(separate process)   (separate process)
  |                      |
  v                      v
writes result to Redis (job_status:<job_id> hash)

Client polls GET /jobs/{job_id} on the gateway until status == "done"
```

The gateway and workers never call each other directly — they only know
about the Redis stream names. That's the point: workers can be scaled
horizontally (run 3 churn-worker containers, they'll load-balance via the
Redis consumer group automatically), and the gateway doesn't need to know
how many workers exist or where they're running.

## Setup

```bash
git clone <your-repo>
cd distributed-ai-microservices
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

## Running it

### Option A — Docker Compose (recommended, matches the architecture diagram exactly)
```bash
docker compose up --build
```
This starts Redis, the gateway, and both workers as four separate
containers. Then in another terminal:
```bash
python test_client.py
```

### Option B — locally, four terminals
```bash
# Terminal 1: Redis (or use docker: docker run -p 6379:6379 redis:7-alpine)
redis-server

# Terminal 2
uvicorn gateway.main:app --port 8000

# Terminal 3
python -m workers.churn_worker

# Terminal 4
python -m workers.forecast_worker
```
Then:
```bash
python test_client.py
```

### Manual test via curl
```bash
curl -X POST http://localhost:8000/jobs/churn \
  -H "Content-Type: application/json" \
  -d '{"tenure_months": 3, "monthly_charges": 95.5, "contract_type": "month-to-month", "has_tech_support": false}'

# use the returned job_id:
curl http://localhost:8000/jobs/<job_id>
```

## How this covers the CV gap

| Gap | Where |
|---|---|
| Distributed architecture | Gateway, churn worker, and forecast worker run as separate processes/containers, coordinated only via Redis — not function calls in one script |
| Message queue (async workflow) | `shared/queue.py` — Redis Streams with consumer groups, not direct HTTP calls between services |
| Cloud-deployable | `docker-compose.yml` — each service is independently containerized and could be deployed to separate hosts/instances as-is |
| AI-integrated software architecture | Real scikit-learn (churn) and statsmodels (forecasting) models running inside the worker processes, not stubs |

## Notes / honest caveats

- The churn model trains on synthetic data at worker startup for
  self-containment (no dataset needed to try this out) — swap
  `train_toy_model()` in `workers/churn_worker.py` for loading your actual
  trained model artifact (e.g. the one from your Customer Churn Predictor
  project) for a real deployment.
- Not tested end-to-end in this sandbox (no Redis/Docker available here) —
  every file is syntax-checked, but run it locally before a demo.
- This uses polling (`GET /jobs/{id}`) rather than webhooks/callbacks for
  simplicity. A production version might add a callback URL field to the
  job input instead.
