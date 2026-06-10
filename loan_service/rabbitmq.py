import json
import os

import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "microservice")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "microservice123")
RABBITMQ_QUEUE = os.getenv("RABBITMQ_QUEUE", "book_events")


def publish_event(event_type: str, payload: dict):
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBITMQ_HOST, credentials=credentials)
    )
    channel = connection.channel()
    channel.queue_declare(queue=RABBITMQ_QUEUE)

    body = json.dumps(
        {
            "event_type": event_type,
            **payload,
        },
        default=str,
    )

    channel.basic_publish(
        exchange="",
        routing_key=RABBITMQ_QUEUE,
        body=body,
    )
    connection.close()
