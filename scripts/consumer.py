#!/usr/bin/env python3
"""
Kafka Consumer Example
A simple Python script to consume messages from Kafka topics
"""

import json
from kafka import KafkaConsumer
from kafka.errors import KafkaError
import argparse
import sys
from datetime import datetime

def create_consumer(topics, group_id="default-group", auto_offset_reset='earliest'):
    """Create and return a Kafka consumer instance"""
    try:
        consumer = KafkaConsumer(
            *topics,
            bootstrap_servers=['localhost:9092'],
            group_id=group_id,
            auto_offset_reset=auto_offset_reset,
            enable_auto_commit=True,
            auto_commit_interval_ms=1000,
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            key_deserializer=lambda x: x.decode('utf-8') if x else None,
            consumer_timeout_ms=1000  # Timeout after 1 second of no messages
        )
        return consumer
    except Exception as e:
        print(f"Error creating consumer: {e}")
        return None

def format_message(message):
    """Format message for display"""
    timestamp = datetime.fromtimestamp(message.timestamp / 1000).strftime('%Y-%m-%d %H:%M:%S')
    
    return f"""
📨 Message Details:
   Topic: {message.topic}
   Partition: {message.partition}
   Offset: {message.offset}
   Key: {message.key}
   Timestamp: {timestamp}
   Value: {json.dumps(message.value, indent=2)}
"""

def main():
    parser = argparse.ArgumentParser(description='Kafka Consumer Example')
    parser.add_argument('--topics', nargs='+', required=True, help='Kafka topics to consume from')
    parser.add_argument('--group-id', default='python-consumer-group', help='Consumer group ID')
    parser.add_argument('--from-beginning', action='store_true', help='Read from beginning of topic')
    parser.add_argument('--max-messages', type=int, help='Maximum number of messages to consume')
    parser.add_argument('--timeout', type=int, default=30, help='Consumer timeout in seconds')
    parser.add_argument('--format', choices=['json', 'simple'], default='json', help='Output format')
    
    args = parser.parse_args()
    
    # Set offset reset based on from_beginning flag
    offset_reset = 'earliest' if args.from_beginning else 'latest'
    
    # Create consumer
    consumer = create_consumer(args.topics, args.group_id, offset_reset)
    if not consumer:
        sys.exit(1)
    
    print(f"🔍 Starting consumer for topics: {args.topics}")
    print(f"👥 Consumer group: {args.group_id}")
    print(f"📍 Reading from: {'beginning' if args.from_beginning else 'latest'}")
    print(f"⏱️  Timeout: {args.timeout} seconds")
    print("-" * 50)
    print("Press Ctrl+C to stop consuming\n")
    
    message_count = 0
    max_messages = args.max_messages or float('inf')
    
    try:
        # Set consumer timeout
        consumer._consumer_timeout_ms = args.timeout * 1000
        
        for message in consumer:
            message_count += 1
            
            if args.format == 'simple':
                print(f"[{message.topic}:{message.partition}:{message.offset}] {message.value}")
            else:
                print(format_message(message))
                print("-" * 50)
            
            if message_count >= max_messages:
                print(f"\n✅ Reached maximum message limit ({max_messages})")
                break
                
    except KeyboardInterrupt:
        print(f"\n⚠️  Interrupted by user after consuming {message_count} messages")
    except Exception as e:
        print(f"\n❌ Error: {e}")
    finally:
        consumer.close()
        print(f"🔒 Consumer closed. Total messages consumed: {message_count}")

if __name__ == "__main__":
    main()
