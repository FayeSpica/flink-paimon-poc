package com.example;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.Initializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class FlinkKafkaIcebergJob {

    private static final Logger LOG = LoggerFactory.getLogger(FlinkKafkaIcebergJob.class);

    public static void main(String[] args) throws Exception {

        // 创建流处理环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(60000); // 启用检查点，每60秒一次
        
        // 创建表环境
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

        // 配置Iceberg Catalog
        configureCatalog(tableEnv);

        // 配置Kafka Source
        KafkaSource<String> kafkaSource = createKafkaSource();

        // 从Kafka消费消息
        DataStream<String> kafkaStream = env
            .fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "Kafka Source");

        // 处理Kafka消息，提取S3路径并转换为Iceberg表
        DataStream<Tuple2<String, String>> processedStream = kafkaStream
            .map(new S3PathProcessor())
            .name("S3 Path Processor");

        // 将处理后的数据转换为表
        Table inputTable = tableEnv.fromDataStream(processedStream, 
            Schema.newBuilder()
                .column("s3_path", DataTypes.STRING())
                .column("table_name", DataTypes.STRING())
                .build());

        // 注册临时视图
        tableEnv.createTemporaryView("s3_paths", inputTable);

        // 异步处理每个S3路径的Parquet文件
        processedStream.addSink(new ParquetToIcebergSink()).name("Parquet to Iceberg Sink");

        LOG.info("Starting Flink Kafka Iceberg Job...");
        env.execute("Flink Kafka Iceberg Job");
    }

    /**
     * 配置Iceberg Catalog
     */
    private static void configureCatalog(StreamTableEnvironment tableEnv) {
        // 获取环境变量
        String awsAccessKey = System.getenv("AWS_ACCESS_KEY_ID");
        String awsSecretKey = System.getenv("AWS_SECRET_ACCESS_KEY");
        String awsRegion = System.getenv("AWS_REGION");
        String s3Bucket = System.getenv("S3_BUCKET");
        String catalogName = System.getenv("CATALOG_NAME");

        if (awsAccessKey == null) awsAccessKey = "minioadmin";
        if (awsSecretKey == null) awsSecretKey = "minioadmin";
        if (awsRegion == null) awsRegion = "us-east-1";
        if (s3Bucket == null) s3Bucket = "iceberg";
        if (catalogName == null) catalogName = "iceberg_catalog";

        // 创建Iceberg Catalog
        String catalogSql = String.format(
            "CREATE CATALOG %s WITH (\n" +
            "  'type'='iceberg',\n" +
            "  'catalog-type'='hadoop',\n" +
            "  'warehouse'='s3a://%s/warehouse',\n" +
            "  's3.endpoint'='%s',\n" +
            "  's3.access-key-id'='%s',\n" +
            "  's3.secret-access-key'='%s',\n" +
            "  's3.path-style-access'='true'\n" +
            ")",
            catalogName, s3Bucket,
            System.getenv("S3_ENDPOINT") != null ? System.getenv("S3_ENDPOINT") : "http://minio:9000",
            awsAccessKey, awsSecretKey
        );

        tableEnv.executeSql(catalogSql);
        tableEnv.executeSql("USE CATALOG " + catalogName);

        // 创建默认数据库
        tableEnv.executeSql("CREATE DATABASE IF NOT EXISTS iceberg_db");
        tableEnv.executeSql("USE iceberg_db");

        LOG.info("Iceberg catalog configured successfully");
    }

    /**
     * 创建Kafka Source
     */
    private static KafkaSource<String> createKafkaSource() {
        String kafkaBootstrapServers = System.getenv("KAFKA_BOOTSTRAP_SERVERS");
        String kafkaTopic = System.getenv("KAFKA_TOPIC");
        String kafkaGroupId = System.getenv("KAFKA_GROUP_ID");

        if (kafkaBootstrapServers == null) kafkaBootstrapServers = "kafka:9092";
        if (kafkaTopic == null) kafkaTopic = "s3-parquet-paths";
        if (kafkaGroupId == null) kafkaGroupId = "flink-iceberg-consumer";

        return KafkaSource.<String>builder()
            .setBootstrapServers(kafkaBootstrapServers)
            .setTopics(kafkaTopic)
            .setGroupId(kafkaGroupId)
            .setStartingOffsets(Initializer.latest())
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .build();
    }

    /**
     * S3路径处理器
     */
    public static class S3PathProcessor implements MapFunction<String, Tuple2<String, String>> {
        @Override
        public Tuple2<String, String> map(String s3Path) throws Exception {
            // 从S3路径中提取表名
            String tableName = extractTableNameFromPath(s3Path);
            LOG.info("Processing S3 path: {} -> table: {}", s3Path, tableName);
            return new Tuple2<>(s3Path, tableName);
        }

        private String extractTableNameFromPath(String s3Path) {
            // 从路径中提取表名的简单逻辑
            // 例如: s3://bucket/data/table_name/file.parquet -> table_name
            try {
                String[] parts = s3Path.replace("s3://", "").split("/");
                if (parts.length >= 3) {
                    return parts[2]; // 假设表名在第三个路径段
                }
                return "default_table";
            } catch (Exception e) {
                LOG.warn("Failed to extract table name from path: {}, using default", s3Path);
                return "default_table";
            }
        }
    }
}