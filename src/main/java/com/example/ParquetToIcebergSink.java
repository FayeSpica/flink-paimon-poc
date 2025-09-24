package com.example;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;

import java.net.URI;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Set;

public class ParquetToIcebergSink extends RichSinkFunction<Tuple2<String, String>> {

    private static final Logger LOG = LoggerFactory.getLogger(ParquetToIcebergSink.class);
    
    private transient TableEnvironment tableEnv;
    private transient S3Client s3Client;
    private transient Set<String> createdTables;

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        // 初始化Table Environment
        EnvironmentSettings settings = EnvironmentSettings
            .newInstance()
            .inStreamingMode()
            .build();
        tableEnv = TableEnvironment.create(settings);
        
        // 重新配置catalog（因为这是新的实例）
        configureCatalog();
        
        // 初始化S3客户端
        initializeS3Client();
        
        // 初始化已创建表的集合
        createdTables = ConcurrentHashMap.newKeySet();
        
        LOG.info("ParquetToIcebergSink initialized");
    }

    @Override
    public void invoke(Tuple2<String, String> value, Context context) throws Exception {
        String s3Path = value.f0;
        String tableName = value.f1;
        
        try {
            // 验证S3文件是否存在
            if (!s3FileExists(s3Path)) {
                LOG.warn("S3 file does not exist: {}", s3Path);
                return;
            }
            
            // 确保Iceberg表存在
            ensureIcebergTableExists(tableName, s3Path);
            
            // 将Parquet数据插入到Iceberg表
            insertParquetDataToIceberg(s3Path, tableName);
            
            LOG.info("Successfully processed S3 file: {} -> table: {}", s3Path, tableName);
            
        } catch (Exception e) {
            LOG.error("Error processing S3 file: {} -> table: {}", s3Path, tableName, e);
            throw e;
        }
    }

    private void configureCatalog() {
        String awsAccessKey = System.getenv("AWS_ACCESS_KEY_ID");
        String awsSecretKey = System.getenv("AWS_SECRET_ACCESS_KEY");
        String s3Bucket = System.getenv("S3_BUCKET");
        String catalogName = System.getenv("CATALOG_NAME");

        if (awsAccessKey == null) awsAccessKey = "minioadmin";
        if (awsSecretKey == null) awsSecretKey = "minioadmin";
        if (s3Bucket == null) s3Bucket = "iceberg";
        if (catalogName == null) catalogName = "iceberg_catalog";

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
        tableEnv.executeSql("CREATE DATABASE IF NOT EXISTS iceberg_db");
        tableEnv.executeSql("USE iceberg_db");
    }

    private void initializeS3Client() {
        String awsAccessKey = System.getenv("AWS_ACCESS_KEY_ID");
        String awsSecretKey = System.getenv("AWS_SECRET_ACCESS_KEY");
        String awsRegion = System.getenv("AWS_REGION");
        String s3Endpoint = System.getenv("S3_ENDPOINT");

        if (awsAccessKey == null) awsAccessKey = "minioadmin";
        if (awsSecretKey == null) awsSecretKey = "minioadmin";
        if (awsRegion == null) awsRegion = "us-east-1";
        if (s3Endpoint == null) s3Endpoint = "http://minio:9000";

        AwsBasicCredentials credentials = AwsBasicCredentials.create(awsAccessKey, awsSecretKey);
        
        s3Client = S3Client.builder()
            .credentialsProvider(StaticCredentialsProvider.create(credentials))
            .region(Region.of(awsRegion))
            .endpointOverride(URI.create(s3Endpoint))
            .forcePathStyle(true)
            .build();
    }

    private boolean s3FileExists(String s3Path) {
        try {
            // 解析S3路径
            String[] parts = s3Path.replace("s3://", "").split("/", 2);
            if (parts.length != 2) {
                LOG.warn("Invalid S3 path format: {}", s3Path);
                return false;
            }
            
            String bucket = parts[0];
            String key = parts[1];
            
            HeadObjectRequest headObjectRequest = HeadObjectRequest.builder()
                .bucket(bucket)
                .key(key)
                .build();
                
            s3Client.headObject(headObjectRequest);
            return true;
            
        } catch (NoSuchKeyException e) {
            return false;
        } catch (Exception e) {
            LOG.warn("Error checking S3 file existence: {}", s3Path, e);
            return false;
        }
    }

    private void ensureIcebergTableExists(String tableName, String s3Path) {
        if (createdTables.contains(tableName)) {
            return; // 表已经存在
        }

        try {
            // 首先检查表是否已存在
            tableEnv.executeSql("DESCRIBE " + tableName);
            createdTables.add(tableName);
            LOG.info("Table {} already exists", tableName);
            
        } catch (Exception e) {
            // 表不存在，创建新表
            createIcebergTableFromParquet(tableName, s3Path);
            createdTables.add(tableName);
        }
    }

    private void createIcebergTableFromParquet(String tableName, String s3Path) {
        try {
            // 使用第一个Parquet文件推断schema并创建Iceberg表
            String createTableSql = String.format(
                "CREATE TABLE %s (\n" +
                "  id BIGINT,\n" +
                "  name STRING,\n" +
                "  age INT,\n" +
                "  email STRING,\n" +
                "  created_at TIMESTAMP(3),\n" +
                "  updated_at TIMESTAMP(3)\n" +
                ") WITH (\n" +
                "  'connector' = 'iceberg',\n" +
                "  'catalog-name' = '%s',\n" +
                "  'database-name' = 'iceberg_db'\n" +
                ")",
                tableName,
                System.getenv("CATALOG_NAME") != null ? System.getenv("CATALOG_NAME") : "iceberg_catalog"
            );

            tableEnv.executeSql(createTableSql);
            LOG.info("Created Iceberg table: {}", tableName);
            
        } catch (Exception e) {
            LOG.error("Failed to create Iceberg table: {}", tableName, e);
            throw new RuntimeException("Failed to create Iceberg table", e);
        }
    }

    private void insertParquetDataToIceberg(String s3Path, String tableName) {
        try {
            // 创建临时表读取Parquet文件
            String tempTableName = "temp_" + tableName + "_" + System.currentTimeMillis();
            
            String createTempTableSql = String.format(
                "CREATE TEMPORARY TABLE %s (\n" +
                "  id BIGINT,\n" +
                "  name STRING,\n" +
                "  age INT,\n" +
                "  email STRING,\n" +
                "  created_at TIMESTAMP(3),\n" +
                "  updated_at TIMESTAMP(3)\n" +
                ") WITH (\n" +
                "  'connector' = 'filesystem',\n" +
                "  'path' = '%s',\n" +
                "  'format' = 'parquet'\n" +
                ")",
                tempTableName, s3Path
            );

            tableEnv.executeSql(createTempTableSql);

            // 插入数据到Iceberg表
            String insertSql = String.format(
                "INSERT INTO %s SELECT * FROM %s",
                tableName, tempTableName
            );

            tableEnv.executeSql(insertSql);

            // 删除临时表
            tableEnv.executeSql("DROP TABLE " + tempTableName);

            LOG.info("Inserted data from {} to Iceberg table {}", s3Path, tableName);

        } catch (Exception e) {
            LOG.error("Failed to insert data from {} to table {}", s3Path, tableName, e);
            throw new RuntimeException("Failed to insert data to Iceberg table", e);
        }
    }

    @Override
    public void close() throws Exception {
        super.close();
        if (s3Client != null) {
            s3Client.close();
        }
        LOG.info("ParquetToIcebergSink closed");
    }
}