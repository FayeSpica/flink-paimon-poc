#!/usr/bin/env python3
"""
发送测试消息到Kafka的脚本
"""

import json
import sys
import os
from kafka import KafkaProducer
from datetime import datetime

def send_test_message(s3_path):
    """发送测试消息到Kafka"""
    
    # Kafka配置
    bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    topic = os.getenv('KAFKA_TOPIC', 's3-parquet-paths')
    
    try:
        # 创建Kafka生产者
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda x: x.encode('utf-8')
        )
        
        # 发送消息
        future = producer.send(topic, value=s3_path)
        result = future.get(timeout=10)
        
        print(f"Message sent successfully: {s3_path}")
        print(f"Topic: {topic}")
        print(f"Partition: {result.partition}")
        print(f"Offset: {result.offset}")
        
        producer.close()
        
    except Exception as e:
        print(f"Error sending message: {e}")
        sys.exit(1)

def main():
    """主函数"""
    if len(sys.argv) != 2:
        print("Usage: python send_test_message.py <s3_path>")
        print("Example: python send_test_message.py s3://parquet-files/data/users/users_batch_1.parquet")
        sys.exit(1)
    
    s3_path = sys.argv[1]
    send_test_message(s3_path)

if __name__ == "__main__":
    main()