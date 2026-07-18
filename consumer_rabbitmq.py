import os
import sys
import json
import time
import http.server
import socketserver
import threading
from urllib.parse import urlparse
from dotenv import load_dotenv
import pika

load_dotenv()

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")

class RabbitMQConsumerService:
    def __init__(self, rabbitmq_url, queue_name):
        self.rabbitmq_url = rabbitmq_url
        self.queue_name = queue_name
        self.latency_log_path = f"/app/benchmarks/latency_rabbitmq_{queue_name}.txt"
        
        # Ensure log directory exists
        os.makedirs(os.path.dirname(self.latency_log_path), exist_ok=True)

    def start(self):
        params = pika.URLParameters(self.rabbitmq_url)
        connection = pika.BlockingConnection(params)
        channel = connection.channel()

        # Declare DLX exchange and queue to ensure they exist
        channel.exchange_declare(exchange='dlx-exchange', exchange_type='fanout', durable=True)
        channel.queue_declare(queue='failed-orders-q', durable=True)
        channel.queue_bind(queue='failed-orders-q', exchange='dlx-exchange')

        # Declare main exchange
        channel.exchange_declare(exchange='order-exchange', exchange_type='direct', durable=True)
        
        # Configure this specific queue with DLX
        queue_args = {
            'x-dead-letter-exchange': 'dlx-exchange'
        }
        channel.queue_declare(queue=self.queue_name, durable=True, arguments=queue_args)
        channel.queue_bind(queue=self.queue_name, exchange='order-exchange', routing_key='order.created')

        # Set prefetch count for concurrency flow control
        channel.basic_qos(prefetch_count=100)
        
        print(f"RabbitMQ Consumer started, listening on queue '{self.queue_name}'...")

        def callback(ch, method, properties, body):
            try:
                data = json.loads(body.decode('utf-8'))
                
                # Check for simulated error condition to trigger DLX routing
                amount = float(data.get("amount", 0.0))
                if amount < 0:
                    # Core Requirement: Reject message with requeue=false to route it to DLX (failed-orders-q)
                    print(f"[{self.queue_name}] Rejecting order {data.get('order_id')} due to negative amount ({amount}). Routing to DLX...")
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                    return

                # Normal processing path
                produced_at = data.get("produced_at")
                if produced_at:
                    latency_ns = time.time_ns() - int(produced_at)
                    with open(self.latency_log_path, "a") as f:
                        f.write(f"{latency_ns}\n")
                        
                # Acknowledge success
                ch.basic_ack(delivery_tag=method.delivery_tag)
                
            except Exception as e:
                print(f"Error processing RabbitMQ message: {e}")
                # Nack message on processing error to prevent message loss
                try:
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                except Exception:
                    pass

        channel.basic_consume(queue=self.queue_name, on_message_callback=callback)
        
        try:
            channel.start_consuming()
        except KeyboardInterrupt:
            channel.stop_consuming()
        finally:
            connection.close()

# HTTP handler for service health checks
class ServiceHealthHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, format, *args):
        pass # Suppress logging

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
        print(f"RabbitMQ Consumer Health API listening on port {port}")
        httpd.serve_forever()

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python consumer_rabbitmq.py [queue_name] [health_port]")
        sys.exit(1)
        
    queue_name = sys.argv[1]
    health_port = int(sys.argv[2]) if len(sys.argv) > 2 else 8080
    
    # Start health HTTP server in a separate daemon thread
    threading.Thread(target=start_health_server, args=(health_port,), daemon=True).start()

    # Run consumer in main thread
    service = RabbitMQConsumerService(RABBITMQ_URL, queue_name)
    service.start()
