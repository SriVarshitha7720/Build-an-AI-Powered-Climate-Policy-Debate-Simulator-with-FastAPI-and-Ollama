import os
import sys
from dotenv import load_dotenv
from confluent_kafka import Consumer, TopicPartition

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
ORDER_TOPIC_NAME = os.getenv("ORDER_TOPIC_NAME", "orders")

def reset_analytics_offset(shift_by=100):
    print(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}...")
    
    # We use a temporary consumer in the analytics-cg group to alter offsets
    config = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': 'analytics-cg',
        'enable.auto.commit': False
    }
    
    consumer = Consumer(config)
    
    try:
        # Define the partitions
        partitions = [
            TopicPartition(ORDER_TOPIC_NAME, 0),
            TopicPartition(ORDER_TOPIC_NAME, 1),
            TopicPartition(ORDER_TOPIC_NAME, 2)
        ]
        
        # Get currently committed offsets
        committed = consumer.committed(partitions, timeout=10.0)
        
        current_offsets = {}
        for tp in committed:
            # tp.offset is -1001 (OFFSET_INVALID) if no offset is committed yet
            current_offsets[tp.partition] = tp.offset if tp.offset >= 0 else 0
            
        total_before = sum(current_offsets.values())
        print(f"Current committed offsets for group 'analytics-cg': {current_offsets} (Total: {total_before})")
        
        if total_before == 0:
            print("Current offsets are already at 0. No reset needed.")
            return
            
        # Shift back by 100
        to_decrease = shift_by
        if total_before <= to_decrease:
            print(f"Total offset ({total_before}) is less than or equal to shift count ({to_decrease}). Resetting all partitions to 0.")
            for p in current_offsets:
                current_offsets[p] = 0
        else:
            # Subtract 100 in total across partitions
            decreased = 0
            for p in sorted(current_offsets.keys()):
                val = current_offsets[p]
                needed = to_decrease - decreased
                if val >= needed:
                    current_offsets[p] = val - needed
                    decreased = to_decrease
                    break
                else:
                    current_offsets[p] = 0
                    decreased += val
                    
        total_after = sum(current_offsets.values())
        print(f"New target offsets: {current_offsets} (Total: {total_after})")
        
        # Commit the new offsets
        new_tps = [TopicPartition(ORDER_TOPIC_NAME, p, current_offsets[p]) for p in current_offsets]
        
        # Assign partitions and commit offsets
        consumer.assign(new_tps)
        consumer.commit(offsets=new_tps, asynchronous=False)
        print("Offsets reset and committed successfully.")
        
    except Exception as e:
        print(f"Error resetting offsets: {e}")
        sys.exit(1)
    finally:
        consumer.close()

if __name__ == "__main__":
    reset_analytics_offset(100)
