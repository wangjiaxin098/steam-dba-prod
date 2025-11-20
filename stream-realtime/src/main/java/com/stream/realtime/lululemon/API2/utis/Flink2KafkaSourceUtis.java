package com.stream.realtime.lululemon.API2.utis;

import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.api.common.serialization.SimpleStringSchema;

public class Flink2KafkaSourceUtis {

    // 定义常量（使用赋值操作符 = ）
    public static final String KAFKA_HOME_ADD = "172.24.56.116:9092";
    public static final String KAFKA_HOME_TOPIC = "realtime_v3_logs";
//    分租默认
    public static final String KAFKA_HOME_groupId = "my-group";


    /**
     * 使用默认服务器地址创建 KafkaSource
     */
    public static KafkaSource<String> createKafkaSource() {
        return KafkaSource.<String>builder()
                .setBootstrapServers(KAFKA_HOME_ADD)
                .setTopics(KAFKA_HOME_TOPIC)
                .setGroupId(KAFKA_HOME_groupId)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
    }

}