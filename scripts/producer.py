#!/usr/bin/env python3
"""
Kafka Producer Example
A simple Python script to produce messages to Kafka topics
"""

import json
import time
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError
import argparse
import sys

def create_producer():
    """Create and return a Kafka producer instance"""
    try:
        producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda x: json.dumps(x).encode('utf-8'),
            key_serializer=lambda x: x.encode('utf-8') if x else None,
            acks='all',  # Wait for all replicas to acknowledge
            retries=3,
            batch_size=16384,
            linger_ms=10,
            buffer_memory=33554432
        )
        return producer
    except Exception as e:
        print(f"Error creating producer: {e}")
        return None

def send_message(producer, topic, message, key=None):
    """Send a message to the specified topic"""
    try:
        future = producer.send(topic, value=message, key=key)
        record_metadata = future.get(timeout=10)
        return record_metadata
    except KafkaError as e:
        print(f"Error sending message: {e}")
        return None

def generate_sample_data(message_type="event"):
    """Generate sample data based on message type"""
    timestamp = datetime.now().isoformat()
    
    if message_type == "event":
        return {
            "event_id": f"evt_{int(time.time())}",
            "event_type": "user_action",
            "user_id": f"user_{hash(timestamp) % 1000}",
            "action": "click",
            "timestamp": timestamp,
            "metadata": {
                "page": "/dashboard",
                "session_id": f"sess_{hash(timestamp) % 100}"
            }
        }
    elif message_type == "log":
        return {
            "log_level": "INFO",
            "service": "web-server",
            "message": "Request processed successfully",
            "timestamp": timestamp,
            "request_id": f"req_{int(time.time())}"
        }
    elif message_type == "metric":
        return {
            "metric_name": "cpu_usage",
            "value": (hash(timestamp) % 100) / 100.0,
            "unit": "percentage",
            "host": "server-01",
            "timestamp": timestamp
        }
    else:
        return {
            "data": f"Sample message generated at {timestamp}",
            "type": message_type,
            "timestamp": timestamp
        }

def main():
    parser = argparse.ArgumentParser(description='Kafka Producer Example')
    parser.add_argument('--topic', required=True, help='Kafka topic to send messages to')
    parser.add_argument('--messages', type=int, default=10, help='Number of messages to send')
    parser.add_argument('--interval', type=float, default=1.0, help='Interval between messages in seconds')
    parser.add_argument('--message-type', default='event', choices=['event', 'log', 'metric', 'custom'],
                       help='Type of sample data to generate')
    parser.add_argument('--key', help='Message key (optional)')
    parser.add_argument('--interactive', action='store_true', help='Interactive mode for custom messages')
    
    args = parser.parse_args()
    
    # Create producer
    producer = create_producer()
    if not producer:
        sys.exit(1)
    
    print(f"🚀 Starting to send {args.messages} messages to topic '{args.topic}'")
    print(f"📊 Message type: {args.message_type}")
    print(f"⏱️  Interval: {args.interval} seconds")
    print("-" * 50)
    
    try:
        if args.interactive:
            print("Interactive mode - type messages (empty line to quit):")
            while True:
                message_text = input("> ")
                if not message_text:
                    break
                
                message = {"text": message_text, "timestamp": datetime.now().isoformat()}
                metadata = send_message(producer, args.topic, message, args.key)
                if metadata:
                    print(f"✅ Sent: partition={metadata.partition}, offset={metadata.offset}")
        else:
            for i in range(args.messages):
                # Generate sample data
                message = generate_sample_data(args.message_type)
                
                # Send message
                metadata = send_message(producer, args.topic, message, args.key)
                
                if metadata:
                    print(f"✅ Message {i+1}/{args.messages} sent to partition {metadata.partition}, offset {metadata.offset}")
                else:
                    print(f"❌ Failed to send message {i+1}")
                
                # Wait before sending next message
                if i < args.messages - 1:
                    time.sleep(args.interval)
        
        # Flush and close producer
        producer.flush()
        print(f"\n🎉 Successfully sent all messages to topic '{args.topic}'")
        
    except KeyboardInterrupt:
        print("\n⚠️  Interrupted by user")
    except Exception as e:
        print(f"\n❌ Error: {e}")
    finally:
        producer.close()

if __name__ == "__main__":
    main()
