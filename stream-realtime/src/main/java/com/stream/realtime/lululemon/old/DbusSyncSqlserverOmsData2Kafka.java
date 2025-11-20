package com.stream.realtime.lululemon.old;

import com.alibaba.fastjson2.JSONObject;
import com.stream.common.KafkaUtils;
import com.stream.realtime.lululemon.func.MaoMergeJsonData;
import com.stream.realtime.lululemon.func.ProcessFixJsonData;
import com.ververica.cdc.connectors.base.options.StartupOptions;
import com.ververica.cdc.connectors.sqlserver.SqlServerSource;
import com.ververica.cdc.debezium.DebeziumSourceFunction;
import com.ververica.cdc.debezium.StringDebeziumDeserializationSchema;
import lombok.SneakyThrows;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.OutputTag;

import java.util.Properties;

public class DbusSyncSqlserverOmsData2Kafka {
    private static final String KAFKA_BOTSTRAP_SERVERS= "172.24.56.116:9092";
    private static final String OMS_ORDER_INFO_REALTIME_ORIGIN_TOPIC="realtime_v3_order_info";
    private static final OutputTag<String> ERROR_PARSE_JSON_DATA_TAG=new OutputTag<String>("ERROR_PARSE_JSON_DATA_TAG"){};
    private static final String FLINK_UID_VERSION = "_v1";

    @SneakyThrows
    public static void main(String[] args) {
        boolean kafkaTopicDelFlag = KafkaUtils.kafkaTopicExists(KAFKA_BOTSTRAP_SERVERS, OMS_ORDER_INFO_REALTIME_ORIGIN_TOPIC);
        KafkaUtils.createKafkaTopic(KAFKA_BOTSTRAP_SERVERS,OMS_ORDER_INFO_REALTIME_ORIGIN_TOPIC,3,(short) 1,kafkaTopicDelFlag);

        System.setProperty("HADOOP_USER_NAME","root");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 禁用检查点避免 HDFS 依赖
        env.disableOperatorChaining();
        env.setParallelism(1);

        Properties debeziumProperties = new Properties();
        debeziumProperties.put("snapshot.mode", "initial");
        debeziumProperties.put("database.history.store.only.monitored.tables.ddl", "true");
        debeziumProperties.put("snapshot.locking.mode", "none");
        debeziumProperties.put("snapshot.fetch.size", "200");
        debeziumProperties.put("connect.timeout.ms", "10000");
        debeziumProperties.put("connect.backoff.max.delay.ms", "10000");

        // 使用 StringDebeziumDeserializationSchema 替代 JsonDebeziumDeserializationSchema
        DebeziumSourceFunction<String> sqlServerSource = SqlServerSource.<String>builder()
                .hostname("172.24.56.116")
                .port(1433)
                .username("sa")
                .password("Wangjiaxin0325")
                .database("realtime_v3")
                .tableList("dbo.oms_order_dtl")
                .startupOptions(StartupOptions.initial())
                .debeziumProperties(debeziumProperties)
                .deserializer(new StringDebeziumDeserializationSchema()) // 使用字符串反序列化器
                .build();

        DataStreamSource<String> dataStreamSource = env.addSource(sqlServerSource, "_transaction_log_source1");
        dataStreamSource.print("原始CDC数据 ==> ");

        SingleOutputStreamOperator<JSONObject> fixJsonDs = dataStreamSource.process(new ProcessFixJsonData(ERROR_PARSE_JSON_DATA_TAG))
                .uid("_processFixJsonAndConvertStr2JsonDs"+FLINK_UID_VERSION)
                .name("processFixJsonAndConvertStr2JsonDs");

        SingleOutputStreamOperator<JSONObject> resultJsonDs = fixJsonDs.map(new MaoMergeJsonData())
                .uid("_MapMergeJsonData"+FLINK_UID_VERSION)
                .name("MapMergeJsonData");

        fixJsonDs.getSideOutput(ERROR_PARSE_JSON_DATA_TAG).print("ERROR_PARSE_JSON_DATA_TAG: ");

        SingleOutputStreamOperator<String> jsonobj2strDs = resultJsonDs.map(JSONObject::toString)
                .uid("_jsonobj2strDs"+FLINK_UID_VERSION)
                .name("jsonobj2strDs");

        jsonobj2strDs.print("Sink To Kafka Data -> ");
        jsonobj2strDs.sinkTo(
                KafkaUtils.buildKafkaSink(KAFKA_BOTSTRAP_SERVERS,OMS_ORDER_INFO_REALTIME_ORIGIN_TOPIC)
        );

        env.execute("DbusSyncSqlserverOmsData2Kafka");
        System.out.println("数据同步完成");
    }
}