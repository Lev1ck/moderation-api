import os

DEFAULT_DSN = "postgresql://postgres:postgres@localhost:5435/hw"
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
MODERATION_TOPIC = "moderation.requests"
MODERATION_DLQ_TOPIC = "moderation.requests.dlq"
CONSUMER_GROUP = "moderation-worker"

MODEL_DELAY_MIN_S = float(os.getenv("MODEL_DELAY_MIN_S", "0.1"))
MODEL_DELAY_MAX_S = float(os.getenv("MODEL_DELAY_MAX_S", "6"))
MODEL_FAILURE_RATE = float(os.getenv("MODEL_FAILURE_RATE", "0"))
MODEL_TIMEOUT_S = float(os.getenv("MODEL_TIMEOUT_S", "3"))
MODEL_MAX_CONCURRENCY = int(os.getenv("MODEL_MAX_CONCURRENCY", "64"))
MODEL_QUEUE_TIMEOUT_S = float(os.getenv("MODEL_QUEUE_TIMEOUT_S", "0.05"))

if not (0 <= MODEL_DELAY_MIN_S <= MODEL_DELAY_MAX_S and 0 <= MODEL_FAILURE_RATE <= 1
        and MODEL_TIMEOUT_S > 0 and MODEL_MAX_CONCURRENCY >= 0 and MODEL_QUEUE_TIMEOUT_S >= 0):
    raise ValueError("Invalid model delay, failure rate, timeout or concurrency")


def get_dsn() -> str:
    return os.getenv("DATABASE_URL", DEFAULT_DSN)


def get_redis_url() -> str:
    return os.getenv("REDIS_URL", "redis://localhost:6379/0")
