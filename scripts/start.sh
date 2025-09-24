#!/bin/bash

# 启动脚本

echo "Starting Flink Kafka Iceberg Processing System..."

# 检查Docker和Docker Compose是否可用
if ! command -v docker &> /dev/null; then
    echo "Error: Docker is not installed or not in PATH"
    exit 1
fi

if ! command -v docker-compose &> /dev/null; then
    echo "Error: Docker Compose is not installed or not in PATH"
    exit 1
fi

# 停止现有的容器（如果有）
echo "Stopping existing containers..."
docker-compose down -v

# 构建镜像
echo "Building Docker images..."
docker-compose build

# 启动服务
echo "Starting services..."
docker-compose up -d zookeeper kafka minio

# 等待基础服务启动
echo "Waiting for base services to start..."
sleep 30

# 初始化MinIO bucket
echo "Initializing MinIO buckets..."
docker-compose up -d minio-init

# 等待初始化完成
sleep 10

# 启动Flink集群
echo "Starting Flink cluster..."
docker-compose up -d jobmanager taskmanager

# 等待Flink集群启动
echo "Waiting for Flink cluster to be ready..."
sleep 20

# 启动Flink作业
echo "Starting Flink job..."
docker-compose up -d flink-job-submitter

# 启动可选服务
echo "Starting optional services..."
docker-compose up -d kafka-ui

# 启动数据生成器（可选）
read -p "Do you want to start the test data generator? (y/n): " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    echo "Starting data generator..."
    docker-compose up -d data-generator
fi

echo ""
echo "System started successfully!"
echo ""
echo "Services available at:"
echo "  - Flink Web UI: http://localhost:8081"
echo "  - Kafka UI: http://localhost:8080"
echo "  - MinIO Console: http://localhost:9001 (admin/minioadmin)"
echo ""
echo "To check logs:"
echo "  docker-compose logs -f [service-name]"
echo ""
echo "To stop all services:"
echo "  docker-compose down"
echo ""