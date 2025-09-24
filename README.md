# Flink Kafka Iceberg 数据处理系统

这是一个基于Apache Flink的实时数据处理系统，用于从Kafka接收S3 Parquet文件路径，并将这些文件转换为Apache Iceberg表格式重新写入S3。

## 系统架构

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│  数据源     │───▶│   Kafka     │───▶│   Flink     │───▶│  Iceberg    │
│ (S3 Path)   │    │  消息队列   │    │ 流处理引擎  │    │ 表存储(S3)  │
└─────────────┘    └─────────────┘    └─────────────┘    └─────────────┘
```

## 主要组件

- **Apache Flink**: 流处理引擎，负责数据转换和处理
- **Apache Kafka**: 消息队列，接收S3文件路径消息
- **Apache Iceberg**: 数据湖表格式，提供ACID事务和模式演进
- **MinIO**: S3兼容的对象存储，用于开发和测试
- **Docker Compose**: 容器编排，简化部署和管理

## 快速开始

### 1. 前置要求

- Docker 20.10+
- Docker Compose 2.0+
- 至少8GB可用内存

### 2. 启动系统

```bash
# 使用启动脚本（推荐）
./scripts/start.sh

# 或者手动启动
docker-compose up -d
```

### 3. 验证服务状态

访问以下Web界面确认服务正常运行：

- **Flink Web UI**: http://localhost:8081
- **Kafka UI**: http://localhost:8080  
- **MinIO控制台**: http://localhost:9001 (用户名/密码: minioadmin/minioadmin)

### 4. 发送测试消息

```bash
# 启动测试数据生成器
docker-compose up -d data-generator

# 或者手动发送消息
cd scripts
python send_test_message.py "s3://parquet-files/data/users/sample.parquet"
```

## 配置说明

### 环境变量

| 变量名 | 默认值 | 说明 |
|--------|--------|------|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka服务器地址 |
| `KAFKA_TOPIC` | `s3-parquet-paths` | Kafka主题名称 |
| `KAFKA_GROUP_ID` | `flink-iceberg-consumer` | 消费者组ID |
| `AWS_ACCESS_KEY_ID` | `minioadmin` | AWS访问密钥 |
| `AWS_SECRET_ACCESS_KEY` | `minioadmin` | AWS秘密密钥 |
| `AWS_REGION` | `us-east-1` | AWS区域 |
| `S3_ENDPOINT` | `http://minio:9000` | S3端点地址 |
| `S3_BUCKET` | `iceberg` | Iceberg表存储桶 |
| `CATALOG_NAME` | `iceberg_catalog` | Iceberg目录名称 |

### Flink配置

关键配置项位于 `docker/flink-conf.yaml`:

```yaml
# 检查点配置
execution.checkpointing.interval: 60s
execution.checkpointing.mode: EXACTLY_ONCE

# S3配置
s3.access-key: minioadmin
s3.secret-key: minioadmin
s3.endpoint: http://minio:9000
s3.path-style-access: true
```

## 数据流程

1. **数据接收**: Flink从Kafka主题 `s3-parquet-paths` 消费消息
2. **路径解析**: 从消息中提取S3 Parquet文件路径和目标表名
3. **文件验证**: 验证S3文件是否存在且可访问
4. **表创建**: 如果目标Iceberg表不存在则自动创建
5. **数据转换**: 读取Parquet文件并转换为Iceberg格式
6. **数据写入**: 将数据写入Iceberg表，保持ACID特性

## 监控和运维

### 查看日志

```bash
# 查看所有服务日志
docker-compose logs -f

# 查看特定服务日志
docker-compose logs -f flink-job-submitter
docker-compose logs -f kafka
docker-compose logs -f minio
```

### 检查Flink作业状态

1. 访问Flink Web UI: http://localhost:8081
2. 检查作业列表和运行状态
3. 查看检查点和反压指标

### 检查Kafka消息

1. 访问Kafka UI: http://localhost:8080
2. 查看主题消息和消费者组状态
3. 监控消息生产和消费速率

### 检查Iceberg表

1. 访问MinIO控制台: http://localhost:9001
2. 浏览 `iceberg` 桶中的表数据
3. 查看表元数据和数据文件

## 故障排除

### 常见问题

1. **Flink作业无法启动**
   - 检查JobManager和TaskManager是否正常运行
   - 确认jar包已正确部署
   - 查看Flink日志了解错误详情

2. **无法连接到Kafka**
   - 确认Kafka服务已启动
   - 检查网络连接和端口配置
   - 验证主题是否已创建

3. **S3连接失败**
   - 确认MinIO服务正常运行
   - 检查访问密钥和端点配置
   - 验证桶是否已创建

4. **内存不足**
   - 增加Docker可用内存
   - 调整Flink内存配置
   - 减少并行度设置

### 性能调优

1. **调整并行度**
   ```yaml
   parallelism.default: 2  # 增加并行度
   ```

2. **优化检查点**
   ```yaml
   execution.checkpointing.interval: 30s  # 减少检查点间隔
   ```

3. **增加内存**
   ```yaml
   taskmanager.memory.process.size: 2048m  # 增加TaskManager内存
   ```

## 停止系统

```bash
# 使用停止脚本
./scripts/stop.sh

# 或者手动停止
docker-compose down

# 清理数据卷（可选）
docker-compose down -v
```

## 开发指南

### 项目结构

```
.
├── src/main/java/com/example/
│   ├── FlinkKafkaIcebergJob.java      # 主程序类
│   └── ParquetToIcebergSink.java      # 数据转换Sink
├── docker/
│   ├── flink-conf.yaml                # Flink配置
│   ├── log4j-console.properties       # 日志配置
│   └── start-flink-job.sh             # 作业启动脚本
├── scripts/
│   ├── start.sh                       # 系统启动脚本
│   ├── stop.sh                        # 系统停止脚本
│   ├── generate_test_data.py          # 测试数据生成器
│   └── send_test_message.py           # 测试消息发送器
├── docker-compose.yml                 # Docker Compose配置
├── Dockerfile                         # Docker镜像构建文件
├── pom.xml                           # Maven项目配置
└── README.md                         # 项目文档
```

### 自定义开发

1. **修改数据模式**: 编辑 `ParquetToIcebergSink.java` 中的表创建逻辑
2. **添加数据转换**: 在 `FlinkKafkaIcebergJob.java` 中添加处理逻辑
3. **调整配置**: 修改环境变量或配置文件
4. **重新构建**: `docker-compose build` 重新构建镜像

## 许可证

MIT License

## 贡献

欢迎提交Issue和Pull Request!