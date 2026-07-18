import os
import threading
from consumer_kafka import KafkaConsumerService, start_health_server
from consumer_rabbitmq import RabbitMQConsumerService

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
ORDER_TOPIC_NAME = os.getenv("ORDER_TOPIC_NAME", "orders")

if __name__ == "__main__":
    print("Starting Notification Service...")
    # Start Health Check Server on port 8080
    threading.Thread(target=start_health_server, args=(8080,), daemon=True).start()

    # Start Kafka Consumer in a separate thread
    kafka_service = KafkaConsumerService(KAFKA_BOOTSTRAP_SERVERS, "notification-cg", ORDER_TOPIC_NAME)
    threading.Thread(target=kafka_service.start, daemon=True).start()

    # Start RabbitMQ Consumer in the main thread
    rabbitmq_service = RabbitMQConsumerService(RABBITMQ_URL, "notification-q")
    rabbitmq_service.start()
