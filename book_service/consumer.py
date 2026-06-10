import os
import pika
import json
import time

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "guest")


def start_consumer():
    while True:
        try:
            credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
            connection = pika.BlockingConnection(
                pika.ConnectionParameters(host=RABBITMQ_HOST, credentials=credentials)
            )
            channel = connection.channel()

            channel.queue_declare(queue='book_events')

            def callback(ch, method, properties, body):
                data = json.loads(body)
                print("📥 Event diterima dari book_service:", data)

            channel.basic_consume(
                queue='book_events',
                on_message_callback=callback,
                auto_ack=True
            )

            print("🚀 Menunggu event dari RabbitMQ...")
            channel.start_consuming()

        except Exception as e:
            print("❌ RabbitMQ belum siap, retry 5 detik...", e)
            time.sleep(5)