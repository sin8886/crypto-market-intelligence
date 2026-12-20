FROM flink:1.20.1-scala_2.12-java17

# Keep the runtime connector version aligned with flink-job/pom.xml.
ADD --chmod=0644 https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-kafka/3.3.0-1.20/flink-connector-kafka-3.3.0-1.20.jar /opt/flink/lib/flink-connector-kafka-3.3.0-1.20.jar
ADD --chmod=0644 https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar /opt/flink/lib/kafka-clients-3.4.0.jar

