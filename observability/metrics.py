from time import perf_counter

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)
from starlette.responses import Response

# Milliseconds for cache hits, dense bounds around the SLO, 3 s timeout and 6 s model tail.
BUCKETS = (.001, .003, .005, .01, .025, .05, .1, .2, .3, .35, .4, .5, .75, 1, 2, 3, 4, 5, 6, 8)
requests = Counter("http_requests_total", "HTTP responses", ["method", "path", "status"])
duration = Histogram("http_request_duration_seconds", "HTTP latency", ["method", "path"], buckets=BUCKETS)
in_flight = Gauge("http_in_flight_requests", "Active HTTP requests")
model_in_flight = Gauge("model_in_flight", "Running synchronous model calls")
model_rejected = Counter("model_rejected_total", "Requests rejected by the model queue")
predictions = Counter("model_predictions_total", "Model outcomes", ["result"])
model_time = Histogram("model_prediction_duration_seconds", "Model latency", buckets=BUCKETS)
cache_requests = Counter("cache_requests_total", "Cache lookups and errors", ["result"])
pool_used = Gauge("db_pool_in_use", "Checked out PostgreSQL connections")
pool_limit = Gauge("db_pool_limit", "Maximum PostgreSQL pool size")
pool_wait = Histogram("db_pool_wait_seconds", "Time to acquire a connection", buckets=BUCKETS)


def metrics():
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


class RequestMetrics:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] in {"/metrics", "/health/live", "/health/ready"}:
            return await self.app(scope, receive, send)

        start = perf_counter()
        status = 500

        async def respond(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        with in_flight.track_inprogress():
            try:
                await self.app(scope, receive, respond)
            finally:
                path = getattr(scope.get("route"), "path", "unmatched")
                method = scope["method"]
                requests.labels(method, path, str(status)).inc()
                duration.labels(method, path).observe(perf_counter() - start)
