"""
Thin wrapper around Redis Streams for the async job workflow:

    gateway.submit_job()  -> XADD to a stream, job status set to "queued"
    worker.consume()      -> XREADGROUP pulls jobs, processes, XACK
    worker.publish_result() -> stores result in a Redis hash, keyed by job_id
    gateway.get_result()  -> reads that hash to answer polling requests

Using Redis Streams (rather than a direct HTTP call from gateway to worker)
is what makes this an actual message-queue-based distributed pipeline: the
gateway and workers don't need to know about each other's network location
or even be running at the same time -- the queue decouples them.
"""
import json
import uuid
import redis

from config import REDIS_URL, CONSUMER_GROUP, JOB_RESULT_TTL_SECONDS


def get_redis_client() -> redis.Redis:
    return redis.from_url(REDIS_URL, decode_responses=True)


def ensure_consumer_group(client: redis.Redis, stream: str, group: str = CONSUMER_GROUP):
    try:
        client.xgroup_create(stream, group, id="0", mkstream=True)
    except redis.exceptions.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise  # group already exists -- fine


def submit_job(client: redis.Redis, stream: str, payload: dict) -> str:
    job_id = str(uuid.uuid4())
    client.xadd(stream, {"job_id": job_id, "payload": json.dumps(payload)})
    client.hset(f"job_status:{job_id}", mapping={"status": "queued", "result": "", "error": ""})
    client.expire(f"job_status:{job_id}", JOB_RESULT_TTL_SECONDS)
    return job_id


def get_job_status(client: redis.Redis, job_id: str) -> dict | None:
    data = client.hgetall(f"job_status:{job_id}")
    if not data:
        return None
    result = json.loads(data["result"]) if data.get("result") else None
    return {
        "job_id": job_id,
        "status": data.get("status", "unknown"),
        "result": result,
        "error": data.get("error") or None,
    }


def mark_processing(client: redis.Redis, job_id: str):
    client.hset(f"job_status:{job_id}", "status", "processing")


def mark_done(client: redis.Redis, job_id: str, result: dict):
    client.hset(f"job_status:{job_id}", mapping={
        "status": "done",
        "result": json.dumps(result),
    })


def mark_failed(client: redis.Redis, job_id: str, error: str):
    client.hset(f"job_status:{job_id}", mapping={"status": "failed", "error": error})


def consume_stream(client: redis.Redis, stream: str, consumer_name: str, group: str = CONSUMER_GROUP,
                    block_ms: int = 5000, count: int = 1):
    """
    Blocking read of new messages for this consumer group. Returns a list of
    (message_id, fields_dict) tuples, or an empty list on timeout.
    """
    response = client.xreadgroup(group, consumer_name, {stream: ">"}, count=count, block=block_ms)
    if not response:
        return []
    _, messages = response[0]
    return messages


def ack_message(client: redis.Redis, stream: str, message_id: str, group: str = CONSUMER_GROUP):
    client.xack(stream, group, message_id)
