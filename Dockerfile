# 使用官方Flink镜像作为基础
FROM flink:1.18.0-scala_2.12-java11

# 安装必要的工具
USER root
RUN apt-get update && apt-get install -y \
    curl \
    wget \
    && rm -rf /var/lib/apt/lists/*

# 设置工作目录
WORKDIR /opt/flink

# 复制项目文件
COPY pom.xml /opt/build/
COPY src/ /opt/build/src/

# 安装Maven并构建项目
RUN curl -fsSL https://archive.apache.org/dist/maven/maven-3/3.9.4/binaries/apache-maven-3.9.4-bin.tar.gz | tar xzf - -C /opt \
    && ln -s /opt/apache-maven-3.9.4/bin/mvn /usr/local/bin/mvn

# 构建项目
WORKDIR /opt/build
RUN mvn clean package -DskipTests

# 复制构建的JAR到Flink lib目录
RUN cp target/flink-kafka-iceberg-1.0-SNAPSHOT.jar /opt/flink/lib/

# 下载必要的连接器JAR文件
RUN wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.0.1-1.18/flink-sql-connector-kafka-3.0.1-1.18.jar
RUN wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-flink-runtime-1.18/1.4.2/iceberg-flink-runtime-1.18-1.4.2.jar
RUN wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar
RUN wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.367/aws-java-sdk-bundle-1.12.367.jar

# 复制配置文件
COPY docker/flink-conf.yaml /opt/flink/conf/
COPY docker/log4j-console.properties /opt/flink/conf/

# 创建启动脚本
COPY docker/start-flink-job.sh /opt/flink/bin/
RUN chmod +x /opt/flink/bin/start-flink-job.sh

# 切换回flink用户
USER flink

# 设置默认命令
CMD ["/opt/flink/bin/start-flink-job.sh"]