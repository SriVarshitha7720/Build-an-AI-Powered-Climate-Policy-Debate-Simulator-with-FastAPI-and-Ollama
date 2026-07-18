import os
import time
import httpx
import pytest
from dotenv import load_dotenv
from confluent_kafka.admin import AdminClient

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
RABBITMQ_API_URL = "http://localhost:15672"
PRODUCER_API_URL = "http://localhost:8081"
ORDER_TOPIC_NAME = "orders"

def test_kafka_topic_partitions():
    """Verify that the 'orders' topic has exactly 3 partitions and a replication factor of 1."""
    admin_client = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    
    # Fetch topic metadata
    metadata = admin_client.list_topics(timeout=10.0)
    assert ORDER_TOPIC_NAME in metadata.topics, f"Kafka topic '{ORDER_TOPIC_NAME}' does not exist."
    
    topic_meta = metadata.topics[ORDER_TOPIC_NAME]
    
    # Assert partition count is 3
    assert len(topic_meta.partitions) == 3, f"Expected 3 partitions, found {len(topic_meta.partitions)}."
    
    # Assert replication factor is 1 (check partition 0's replica count)
    replica_count = len(topic_meta.partitions[0].replicas)
    assert replica_count == 1, f"Expected replication factor of 1, found {replica_count}."

def test_rabbitmq_bindings():
    """Verify that the 'order-exchange' binds to the inventory, notification, and analytics queues using routing key 'order.created'."""
    url = f"{RABBITMQ_API_URL}/api/exchanges/%2F/order-exchange/bindings/source"
    
    r = httpx.get(url, auth=("guest", "guest"), timeout=5.0)
    assert r.status_code == 200, f"Failed to retrieve exchange bindings: {r.text}"
    
    bindings = r.json()
    expected_queues = {"inventory-q", "notification-q", "analytics-q"}
    actual_bindings = set()
    
    for binding in bindings:
        dest = binding.get("destination")
        routing_key = binding.get("routing_key")
        if dest in expected_queues and routing_key == "order.created":
            actual_bindings.add(dest)
            
    assert actual_bindings == expected_queues, f"Bindings missing or incorrect. Found: {actual_bindings}"

def test_rabbitmq_dlx_routing():
    """Verify that publishing a negative amount message causes it to be rejected and routed to the dead-letter queue (failed-orders-q)."""
    # 1. Query initial depth of failed-orders-q
    url = f"{RABBITMQ_API_URL}/api/queues/%2F/failed-orders-q"
    r = httpx.get(url, auth=("guest", "guest"), timeout=5.0)
    assert r.status_code == 200
    initial_depth = r.json().get("messages", 0)
    
    # 2. Publish 1 message with a negative amount to trigger a NACK
    produce_url = f"{PRODUCER_API_URL}/produce/rabbitmq"
    r = httpx.post(produce_url, json={"count": 1, "size_kb": 1.0, "amount": -50.0}, timeout=5.0)
    assert r.status_code == 200
    
    # 3. Poll DLQ depth to confirm it increases by 3 (1 message processed and rejected by 3 distinct queues)
    success = False
    for _ in range(50):
        time.sleep(0.1)
        r = httpx.get(url, auth=("guest", "guest"), timeout=5.0)
        current_depth = r.json().get("messages", 0)
        if current_depth == initial_depth + 3:
            success = True
            break
            
    assert success, f"Rejected messages failed to route to failed-orders-q. Expected depth: {initial_depth + 3}, Actual: {current_depth}"
