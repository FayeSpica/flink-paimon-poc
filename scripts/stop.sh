#!/bin/bash

# 停止脚本

echo "Stopping Flink Kafka Iceberg Processing System..."

# 停止所有服务
docker-compose down

# 可选：清理数据卷
read -p "Do you want to remove all data volumes? (y/n): " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    echo "Removing data volumes..."
    docker-compose down -v
    docker volume prune -f
fi

# 可选：清理镜像
read -p "Do you want to remove Docker images? (y/n): " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    echo "Removing Docker images..."
    docker-compose down --rmi all
fi

echo "System stopped successfully!"