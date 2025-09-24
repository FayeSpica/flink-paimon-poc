#!/usr/bin/env python3
"""
测试数据生成器
生成样本Parquet文件并发送S3路径到Kafka
"""

import json
import time
import random
import os
from datetime import datetime, timedelta
import pandas as pd
import boto3
from kafka import KafkaProducer
from botocore.config import Config
import logging

# 配置日志
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# 配置参数
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 's3-parquet-paths')
S3_ENDPOINT = os.getenv('S3_ENDPOINT', 'http://minio:9000')
AWS_ACCESS_KEY_ID = os.getenv('AWS_ACCESS_KEY_ID', 'minioadmin')
AWS_SECRET_ACCESS_KEY = os.getenv('AWS_SECRET_ACCESS_KEY', 'minioadmin')
S3_BUCKET = 'parquet-files'

def create_s3_client():
    """创建S3客户端"""
    return boto3.client(
        's3',
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        config=Config(
            region_name='us-east-1',
            s3={'addressing_style': 'path'}
        )
    )

def create_kafka_producer():
    """创建Kafka生产者"""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda x: x.encode('utf-8'),
        max_retries=5,
        retry_backoff_ms=1000
    )

def generate_sample_data(num_records=1000):
    """生成样本数据"""
    data = []
    base_time = datetime.now() - timedelta(days=30)
    
    for i in range(num_records):
        record = {
            'id': i + 1,
            'name': f'user_{i+1}',
            'age': random.randint(18, 80),
            'email': f'user_{i+1}@example.com',
            'created_at': base_time + timedelta(
                days=random.randint(0, 30),
                hours=random.randint(0, 23),
                minutes=random.randint(0, 59)
            ),
            'updated_at': datetime.now()
        }
        data.append(record)
    
    return pd.DataFrame(data)

def upload_parquet_to_s3(df, s3_client, table_name, file_suffix):
    """上传Parquet文件到S3"""
    try:
        # 创建bucket（如果不存在）
        try:
            s3_client.head_bucket(Bucket=S3_BUCKET)
        except:
            s3_client.create_bucket(Bucket=S3_BUCKET)
            logger.info(f"Created bucket: {S3_BUCKET}")
        
        # 生成文件名
        filename = f"/tmp/{table_name}_{file_suffix}.parquet"
        s3_key = f"data/{table_name}/{table_name}_{file_suffix}.parquet"
        
        # 保存为Parquet文件
        df.to_parquet(filename, index=False)
        
        # 上传到S3
        s3_client.upload_file(filename, S3_BUCKET, s3_key)
        
        # 删除本地文件
        os.remove(filename)
        
        s3_path = f"s3://{S3_BUCKET}/{s3_key}"
        logger.info(f"Uploaded: {s3_path}")
        
        return s3_path
        
    except Exception as e:
        logger.error(f"Error uploading to S3: {e}")
        return None

def send_to_kafka(producer, s3_path):
    """发送S3路径到Kafka"""
    try:
        message = json.dumps({
            'source_path': s3_path,
            'timestamp': datetime.now().isoformat(),
            'event_type': 'parquet_file_uploaded'
        })
        
        future = producer.send(KAFKA_TOPIC, value=s3_path)
        result = future.get(timeout=10)
        
        logger.info(f"Sent to Kafka: {s3_path}")
        return True
        
    except Exception as e:
        logger.error(f"Error sending to Kafka: {e}")
        return False

def main():
    """主函数"""
    logger.info("Starting test data generator...")
    
    # 等待服务启动
    time.sleep(30)
    
    # 创建客户端
    s3_client = create_s3_client()
    
    # 等待Kafka准备就绪
    kafka_ready = False
    for attempt in range(30):
        try:
            producer = create_kafka_producer()
            kafka_ready = True
            logger.info("Kafka is ready")
            break
        except Exception as e:
            logger.info(f"Waiting for Kafka... (attempt {attempt + 1})")
            time.sleep(5)
    
    if not kafka_ready:
        logger.error("Kafka is not ready, exiting")
        return
    
    # 生成测试数据
    tables = ['users', 'orders', 'products', 'transactions']
    
    for i in range(10):  # 生成10批数据
        for table_name in tables:
            logger.info(f"Generating data for table: {table_name}, batch: {i+1}")
            
            # 生成数据
            df = generate_sample_data(random.randint(500, 2000))
            
            # 上传到S3
            s3_path = upload_parquet_to_s3(s3_client, table_name, f"batch_{i+1}")
            
            if s3_path:
                # 发送到Kafka
                send_to_kafka(producer, s3_path)
                
                # 等待一段时间
                time.sleep(random.randint(5, 15))
    
    logger.info("Test data generation completed")
    
    # 保持运行以便手动测试
    logger.info("Keeping container running for manual testing...")
    while True:
        time.sleep(60)

if __name__ == "__main__":
    main()