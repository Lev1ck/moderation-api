import os

DEFAULT_DSN = "postgresql://postgres:postgres@localhost:5435/hw"
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
MODERATION_TOPIC = "moderation.requests"
MODERATION_DLQ_TOPIC = "moderation.requests.dlq"
CONSUMER_GROUP = "moderation-worker"


def get_dsn() -> str:
    return os.getenv("DATABASE_URL", DEFAULT_DSN)
