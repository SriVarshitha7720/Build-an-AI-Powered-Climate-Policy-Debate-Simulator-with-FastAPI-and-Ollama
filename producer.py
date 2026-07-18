import os
import json
import time
import uuid
import http.server
import socketserver
import threading
from urllib.parse import urlparse, parse_qs
from dotenv import load_dotenv
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
import pika

load_dotenv()

# Env variables
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
ORDER_TOPIC_NAME = os.getenv("ORDER_TOPIC_NAME", "orders")
ORDER_EXCHANGE_NAME = os.getenv("ORDER_EXCHANGE_NAME", "order-exchange")

print(f"Producer Configs:")
print(f"KAFKA_BOOTSTRAP_SERVERS: {KAFKA_BOOTSTRAP_SERVERS}")
print(f"RABBITMQ_URL: {RABBITMQ_URL}")
print(f"ORDER_TOPIC_NAME: {ORDER_TOPIC_NAME}")
print(f"ORDER_EXCHANGE_NAME: {ORDER_EXCHANGE_NAME}")

# Initialize Kafka Producer
kafka_producer_config = {
    'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
    'client.id': 'order-producer',
    # Enable high throughput settings
    'linger.ms': 5,
    'batch.num.messages': 1000
}
kafka_producer = None

def init_kafka():
    global kafka_producer
    try:
        # Create Topic
        admin_client = AdminClient({'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS})
        topic_metadata = admin_client.list_topics(timeout=10)
        if ORDER_TOPIC_NAME not in topic_metadata.topics:
            print(f"Creating Kafka topic '{ORDER_TOPIC_NAME}' with 3 partitions...")
            new_topic = NewTopic(ORDER_TOPIC_NAME, num_partitions=3, replication_factor=1)
            admin_client.create_topics([new_topic])[ORDER_TOPIC_NAME].result()
            print("Kafka topic created successfully.")
        else:
            print(f"Kafka topic '{ORDER_TOPIC_NAME}' already exists.")
        
        kafka_producer = Producer(kafka_producer_config)
    except Exception as e:
        print(f"Warning: Kafka init failed: {e}")

# Initialize RabbitMQ exchange/queues
def init_rabbitmq():
    try:
        params = pika.URLParameters(RABBITMQ_URL)
        connection = pika.BlockingConnection(params)
        channel = connection.channel()

        # Dead Letter Exchange setup
        channel.exchange_declare(exchange='dlx-exchange', exchange_type='fanout', durable=True)
        channel.queue_declare(queue='failed-orders-q', durable=True)
        channel.queue_bind(queue='failed-orders-q', exchange='dlx-exchange')

        # Main Exchange and Queue setup with DLX config
        channel.exchange_declare(exchange=ORDER_EXCHANGE_NAME, exchange_type='direct', durable=True)
        
        queue_args = {
            'x-dead-letter-exchange': 'dlx-exchange'
        }

        for queue_name in ['inventory-q', 'notification-q', 'analytics-q']:
            channel.queue_declare(queue=queue_name, durable=True, arguments=queue_args)
            channel.queue_bind(queue=queue_name, exchange=ORDER_EXCHANGE_NAME, routing_key='order.created')

        connection.close()
        print("RabbitMQ exchange and queues initialized successfully.")
    except Exception as e:
        print(f"Warning: RabbitMQ init failed: {e}")

# Helper to generate order payloads
def generate_order(size_kb=1.0, amount=None):
    order_id = str(uuid.uuid4())
    base_data = {
        "order_id": order_id,
        "user_id": str(uuid.uuid4()),
        "product_id": str(uuid.uuid4()),
        "amount": amount if amount is not None else 100.0,
        "timestamp": int(time.time() * 1000),
        "produced_at": time.time_ns()
    }
    
    # Pad to required size (KB)
    base_json_len = len(json.dumps(base_data))
    padding_len = int(size_kb * 1024) - base_json_len
    if padding_len > 0:
        base_data["padding"] = "x" * padding_len
        
    return order_id, base_data

# Delivery callback for Kafka
def kafka_delivery_report(err, msg):
    if err is not None:
        print(f"Kafka delivery failed: {err}")

# HTTP Request Handler for API controls
class ProducerAPIHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, format, *args):
        pass # Suppress logging request details to keep console clean

    def do_GET(self):
        url_parsed = urlparse(self.path)
        if url_parsed.path == "/health":
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"status": "ok"}')
        else:
            self.send_response(404)
            self.end_headers()

    def do_POST(self):
        url_parsed = urlparse(self.path)
        content_length = int(self.headers.get('Content-Length', 0))
        post_data = self.rfile.read(content_length)
        
        try:
            params = json.loads(post_data.decode('utf-8'))
        except Exception:
            params = {}

        count = int(params.get("count", 1))
        size_kb = float(params.get("size_kb", 1.0))
        amount = params.get("amount", None)

        if url_parsed.path == "/produce/kafka":
            success_count = self.produce_kafka_batch(count, size_kb, amount)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"status": "success", "count": success_count}).encode('utf-8'))

        elif url_parsed.path == "/produce/rabbitmq":
            success_count = self.produce_rabbitmq_batch(count, size_kb, amount)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"status": "success", "count": success_count}).encode('utf-8'))
        else:
            self.send_response(404)
            self.end_headers()

    def produce_kafka_batch(self, count, size_kb, amount):
        global kafka_producer
        if kafka_producer is None:
            kafka_producer = Producer(kafka_producer_config)
            
        success = 0
        for _ in range(count):
            order_id, order_data = generate_order(size_kb, amount)
            payload = json.dumps(order_data).encode('utf-8')
            # Partitioning by key (order_id)
            kafka_producer.produce(
                ORDER_TOPIC_NAME, 
                key=order_id.encode('utf-8'), 
                value=payload, 
                callback=kafka_delivery_report
            )
            success += 1
        kafka_producer.flush()
        return success

    def produce_rabbitmq_batch(self, count, size_kb, amount):
        success = 0
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            
            for _ in range(count):
                _, order_data = generate_order(size_kb, amount)
                payload = json.dumps(order_data)
                channel.basic_publish(
                    exchange=ORDER_EXCHANGE_NAME,
                    routing_key='order.created',
                    body=payload,
                    properties=pika.BasicProperties(
                        delivery_mode=2 # persistent message
                    )
                )
                success += 1
            connection.close()
        except Exception as e:
            print(f"RabbitMQ publishing batch failed: {e}")
        return success

def run_server(port=8080):
    socketserver.TCPServer.allow_reuse_address = True
    with socketserver.TCPServer(("", port), ProducerAPIHandler) as httpd:
        print(f"Producer API listening on port {port}")
        httpd.serve_forever()

if __name__ == "__main__":
    # Initialize systems
    init_kafka()
    init_rabbitmq()
    
    # Start web server
    run_server(8080)
