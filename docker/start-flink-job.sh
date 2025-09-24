#!/bin/bash

# Flink作业启动脚本

echo "Starting Flink Kafka Iceberg Job..."

# 等待JobManager启动
echo "Waiting for JobManager to be ready..."
until curl -f http://jobmanager:8081/config > /dev/null 2>&1; do
    echo "JobManager not ready yet, waiting..."
    sleep 5
done

echo "JobManager is ready, submitting job..."

# 提交Flink作业
/opt/flink/bin/flink run \
    --class com.example.FlinkKafkaIcebergJob \
    --jobmanager jobmanager:8123 \
    /opt/flink/lib/flink-kafka-iceberg-1.0-SNAPSHOT.jar

echo "Job submitted successfully!"

# 保持容器运行
tail -f /dev/null