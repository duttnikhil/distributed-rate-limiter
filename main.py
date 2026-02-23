from fastapi import FastAPI, HTTPException
from redis_simulator import RedisSimulator
import time
import heapq

app = FastAPI()
redis = RedisSimulator()
tenant_limits = {
    "tenantA": 5,
    "tenantB": 2,
}
priority_queue = []

# LIMIT = 5          # 5 requests
WINDOW_SIZE = 10   # per 10 seconds


async def is_allowed(client_id: str, tenant_id: str, limit: int):
    now = time.time()
    current_window = int(now // WINDOW_SIZE)
    previous_window = current_window - 1

    current_key = f"{tenant_id}:{client_id}:{current_window}"
    previous_key = f"{tenant_id}:{client_id}:{previous_window}" 

    current_count = int(await redis.get(current_key) or 0)
    previous_count = int(await redis.get(previous_key) or 0)

    elapsed = now % WINDOW_SIZE
    weight = (WINDOW_SIZE - elapsed) / WINDOW_SIZE

    effective_count = previous_count * weight + current_count

    if effective_count >= limit:
        return False

    await redis.incr(current_key)
    await redis.expire(current_key, WINDOW_SIZE * 2)

    return True


@app.get("/")
async def home():
    return {"message": "Rate Limiter Running"}


@app.post("/v1/rate-limit/check")
async def check(client_id: str, tenant_id: str, priority: int = 2):
    limit = tenant_limits.get(tenant_id, 5)
    allowed = await is_allowed(client_id, tenant_id, limit)

    if allowed:
        return {"status": "allowed"}

    # If not allowed → queue it
    heapq.heappush(priority_queue, (priority, time.time(), client_id))

    return {"status": "queued", "queue_size": len(priority_queue)}


@app.post("/v1/queue/process")
async def process_queue():
    if not priority_queue:
        return {"message": "Queue empty"}

    now = time.time()

    new_heap = []
    for priority, timestamp, client_id in priority_queue:
        wait_time = now - timestamp
        if priority == 2 and wait_time > 5:
            priority = 1
        new_heap.append((priority, timestamp, client_id))

    heapq.heapify(new_heap)
    priority_queue.clear()
    priority_queue.extend(new_heap)

    item = heapq.heappop(priority_queue)
    return {"processed": item}