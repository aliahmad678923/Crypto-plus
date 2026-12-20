"""RabbitMQ helpers shared by the ingestor and the workers.

batches.raw  - one message per staged batch, read by the workers
batches.dead - dead-letter queue: batches that failed 3 times end up here
"""
import json
import logging
import time

import pika

from settings import settings

QUEUE = "batches.raw"
DEAD_LETTER_QUEUE = "batches.dead"

# pika logs every connection step; only show its warnings and errors
logging.getLogger("pika").setLevel(logging.WARNING)


def connect() -> pika.BlockingConnection:
    """Connect to RabbitMQ, retrying for a while if it is still starting."""
    credentials = pika.PlainCredentials(settings.rabbitmq_user, settings.rabbitmq_password)
    parameters = pika.ConnectionParameters(host=settings.rabbitmq_host, credentials=credentials)
    for attempt in range(1, 11):
        try:
            return pika.BlockingConnection(parameters)
        except pika.exceptions.AMQPConnectionError:
            logging.warning("RabbitMQ not ready (attempt %d/10), waiting 3 s", attempt)
            time.sleep(3)
    raise RuntimeError("Could not connect to RabbitMQ")


def declare_queues(channel) -> None:
    """Create both queues (safe to call many times).

    A message rejected from batches.raw is moved to batches.dead by RabbitMQ.
    """
    channel.queue_declare(queue=DEAD_LETTER_QUEUE, durable=True)
    channel.queue_declare(queue=QUEUE, durable=True, arguments={
        "x-dead-letter-exchange": "",
        "x-dead-letter-routing-key": DEAD_LETTER_QUEUE,
    })


def publish_batch(channel, batch_id: str, source: str, file_path: str) -> None:
    """Send one message for one batch. delivery_mode=2 keeps it on disk."""
    body = json.dumps({"batch_id": batch_id, "source": source, "file_path": file_path})
    channel.basic_publish(
        exchange="",
        routing_key=QUEUE,
        body=body,
        properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
    )
