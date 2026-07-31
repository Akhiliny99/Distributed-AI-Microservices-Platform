import os
from dotenv import load_dotenv

load_dotenv()

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
GATEWAY_PORT = int(os.getenv("GATEWAY_PORT", "8000"))
JOB_RESULT_TTL_SECONDS = int(os.getenv("JOB_RESULT_TTL_SECONDS", "3600"))

# Redis Stream names -- one stream per job type/service
CHURN_STREAM = "jobs:churn"
FORECAST_STREAM = "jobs:forecast"

# Consumer group name shared by workers of the same type
CONSUMER_GROUP = "workers"
