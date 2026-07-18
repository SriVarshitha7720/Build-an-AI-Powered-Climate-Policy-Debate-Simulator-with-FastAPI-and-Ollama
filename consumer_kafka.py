import os
import sys
import json
import time
import http.server
import socketserver
import threading
from urllib.parse import urlparse
from dotenv import load_dotenv
from confluent_kafka import Consumer, KafkaError

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
ORDER_TOPIC_NAME = os.getenv("ORDER_TOPIC_NAME", "orders")

class KafkaConsumerService:
    def __init__(self, bootstrap_servers, group_id, topic_name):
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self.topic_name = topic_name
        self.running = False
        self.consumer = None
        self.latency_log_path = f"/app/benchmarks/latency_kafka_{group_id}.txt"
        
        # Ensure log directory exists
        os.makedirs(os.path.dirname(self.latency_log_path), exist_ok=True)

    def start(self):
        self.running = True
        config = {
            'bootstrap.servers': self.bootstrap_servers,
            'group.id': self.group_id,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False # Core Requirement: Disable auto commits
        }
        self.consumer = Consumer(config)
        self.consumer.subscribe([self.topic_name])
        print(f"Kafka Consumer {self.group_id} started, polling topic '{self.topic_name}'...")

        try:
            while self.running:
                msg = self.consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    else:
                        print(f"Kafka Consumer error in group {self.group_id}: {msg.error()}")
                        break

                # Process message
                payload = msg.value().decode('utf-8')
                try:
                    data = json.loads(payload)
                    produced_at = data.get("produced_at")
                    if produced_at:
                        # Capture received timestamp and log total latency (nanoseconds)
                        latency_ns = time.time_ns() - int(produced_at)
                        with open(self.latency_log_path, "a") as f:
                            f.write(f"{latency_ns}\n")
                except Exception as e:
                    print(f"Error parsing Kafka message in {self.group_id}: {e}")

                # Core Requirement: Manual Offset Commit synchronous after message business logic succeeds
                try:
                    self.consumer.commit(message=msg, asynchronous=False)
                except Exception as e:
                    print(f"Kafka offset commit failed: {e}")
                    
        except Exception as e:
            print(f"Consumer loop exception in {self.group_id}: {e}")
        finally:
            print(f"Closing consumer in {self.group_id}")
            self.consumer.close()

    def stop(self):
        self.running = False

# HTTP handler for service health checks
class ServiceHealthHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, format, *args):
        pass # Suppress log output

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

def start_health_server(port):
    socketserver.TCPServer.allow_reuse_address = True
    with socketserver.TCPServer(("", port), ServiceHealthHandler) as httpd:
        print(f"Kafka Consumer Health API listening on port {port}")
        httpd.serve_forever()

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python consumer_kafka.py [group_id] [health_port]")
        sys.exit(1)
        
    group_id = sys.argv[1]
    health_port = int(sys.argv[2]) if len(sys.argv) > 2 else 8080
    
    # Start health HTTP server in a separate daemon thread
    threading.Thread(target=start_health_server, args=(health_port,), daemon=True).start()

    # Run consumer in main thread
    service = KafkaConsumerService(KAFKA_BOOTSTRAP_SERVERS, group_id, ORDER_TOPIC_NAME)
    service.start()
