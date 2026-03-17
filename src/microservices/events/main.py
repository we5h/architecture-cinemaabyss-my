import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [events-service] %(message)s",
)
logger = logging.getLogger(__name__)

KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "kafka:9092")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "events-service-group")

USER_TOPIC = "user-events"
PAYMENT_TOPIC = "payment-events"
MOVIE_TOPIC = "movie-events"

producer: Optional[AIOKafkaProducer] = None
consumer: Optional[AIOKafkaConsumer] = None
consumer_task: Optional[asyncio.Task] = None


class MovieEventRequest(BaseModel):
    movie_id: int
    title: str
    action: str
    user_id: int


class UserEventRequest(BaseModel):
    user_id: int
    username: str
    action: str
    timestamp: str


class PaymentEventRequest(BaseModel):
    payment_id: int
    user_id: int
    amount: float
    status: str
    timestamp: str
    method_type: str


async def consume_messages() -> None:
    global consumer
    assert consumer is not None

    logger.info("Kafka consumer started. Brokers=%s", KAFKA_BROKERS)

    try:
        async for msg in consumer:
            try:
                payload = json.loads(msg.value.decode("utf-8"))
            except Exception:
                logger.exception(
                    "Failed to decode Kafka message. topic=%s partition=%s offset=%s raw=%s",
                    msg.topic,
                    msg.partition,
                    msg.offset,
                    msg.value,
                )
                continue

            logger.info(
                "Processed event | topic=%s partition=%s offset=%s payload=%s",
                msg.topic,
                msg.partition,
                msg.offset,
                payload,
            )
    except asyncio.CancelledError:
        logger.info("Kafka consumer task cancelled")
        raise
    except Exception:
        logger.exception("Kafka consumer crashed")


async def publish_event(topic: str, event: Dict[str, Any]) -> Dict[str, Any]:
    global producer

    if producer is None:
        raise HTTPException(status_code=503, detail="Kafka producer is not ready")

    try:
        metadata = await producer.send_and_wait(
            topic=topic,
            value=json.dumps(event).encode("utf-8"),
            key=str(event.get("entity_id", "unknown")).encode("utf-8"),
        )
    except Exception as exc:
        logger.exception("Failed to publish event to Kafka")
        raise HTTPException(status_code=502, detail=f"Kafka publish failed: {exc}")

    logger.info(
        "Produced event | topic=%s partition=%s offset=%s payload=%s",
        metadata.topic,
        metadata.partition,
        metadata.offset,
        event,
    )

    return {
        "status": "success",
        "topic": metadata.topic,
        "partition": metadata.partition,
        "offset": metadata.offset,
    }


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer, consumer, consumer_task

    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BROKERS)
    consumer = AIOKafkaConsumer(
        USER_TOPIC,
        PAYMENT_TOPIC,
        MOVIE_TOPIC,
        bootstrap_servers=KAFKA_BROKERS,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )

    await producer.start()
    await consumer.start()

    logger.info("Kafka producer started. Brokers=%s", KAFKA_BROKERS)
    logger.info("Kafka consumer subscribed to topics: %s, %s, %s", USER_TOPIC, PAYMENT_TOPIC, MOVIE_TOPIC)

    consumer_task = asyncio.create_task(consume_messages())

    try:
        yield
    finally:
        if consumer_task:
            consumer_task.cancel()
            try:
                await consumer_task
            except asyncio.CancelledError:
                pass

        if consumer:
            await consumer.stop()
            logger.info("Kafka consumer stopped")

        if producer:
            await producer.stop()
            logger.info("Kafka producer stopped")


app = FastAPI(title="CinemaAbyss Events Service", lifespan=lifespan)


@app.get("/api/events/health")
async def health():
    return {
        "status": True,
        "service": "events-service",
        "kafka_brokers": KAFKA_BROKERS,
    }


@app.post("/api/events/movie", status_code=201)
async def create_movie_event(request: MovieEventRequest):
    event = {
        "event_type": "movie",
        "entity_id": request.movie_id,
        "movie_id": request.movie_id,
        "title": request.title,
        "action": request.action,
        "user_id": request.user_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    return await publish_event(MOVIE_TOPIC, event)


@app.post("/api/events/user", status_code=201)
async def create_user_event(request: UserEventRequest):
    event = {
        "event_type": "user",
        "entity_id": request.user_id,
        "user_id": request.user_id,
        "username": request.username,
        "action": request.action,
        "timestamp": request.timestamp,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    return await publish_event(USER_TOPIC, event)


@app.post("/api/events/payment", status_code=201)
async def create_payment_event(request: PaymentEventRequest):
    event = {
        "event_type": "payment",
        "entity_id": request.payment_id,
        "payment_id": request.payment_id,
        "user_id": request.user_id,
        "amount": request.amount,
        "status_value": request.status,
        "timestamp": request.timestamp,
        "method_type": request.method_type,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    return await publish_event(PAYMENT_TOPIC, event)
