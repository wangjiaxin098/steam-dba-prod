package com.stream.realtime.lululemon.sql;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.stream.common.EnvironmentSettingUtils;
import com.stream.common.KafkaUtils;
import com.stream.realtime.lululemon.func.MaoMergeJsonData;
import com.ververica.cdc.connectors.base.options.StartupOptions;
import com.ververica.cdc.connectors.sqlserver.SqlServerSource;
import com.ververica.cdc.debezium.DebeziumSourceFunction;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import lombok.SneakyThrows;
import org.apache.flink.api.common.functions.FilterFunction;
//import org.apache.flink.api.common.functions.ProcessFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DeleteTopicsResult;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

public class ObusSyncSqlserverOmsSysData2Kafka {

    @SneakyThrows
    public static void main(String[] args) {

        System.setProperty("HADOOP_USER_NAME", "root");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.disableOperatorChaining();
        // 启用检查点并使用本地文件系统（避免 HDFS 依赖问题）
        env.enableCheckpointing(60000); // 60秒间隔

        // 使用本地文件系统而不是 HDFS
        env.getCheckpointConfig().setCheckpointStorage("file:///D:/Flink_HDFS/");

        // 设置并行度
        env.setParallelism(1);

        // Kafka 配置
        String bootstrapServers = "172.24.56.116:9092";
        String topicName = "realtime_v3_order_info";

        // 处理 Kafka 主题
        handleKafkaTopic(bootstrapServers, topicName);

        Properties debeziumProperties = new Properties();
        debeziumProperties.put("snapshot.mode", "initial");
        debeziumProperties.put("database.history.store.only.monitored.tables.ddl", "true");
        debeziumProperties.put("snapshot.locking.mode", "none");
        debeziumProperties.put("snapshot.fetch.size", 200);

        // 添加连接超时和重试配置
        debeziumProperties.put("connect.timeout.ms", "10000");
        debeziumProperties.put("connect.backoff.max.delay.ms", "10000");


        DebeziumSourceFunction<String> sqlServerSource = SqlServerSource.<String>builder()
                .hostname("172.24.56.116")
                .port(1433)
                .username("sa")
                .password("Wangjiaxin0325")
                .database("realtime_v3")
                .tableList("dbo.oms_order_dtl")
                .startupOptions(StartupOptions.initial())
                .debeziumProperties(debeziumProperties)
                .deserializer(new JsonDebeziumDeserializationSchema())
                .build();

        DataStreamSource<String> datasourceStream = env.addSource(sqlServerSource);


        SingleOutputStreamOperator<JSONObject> converStr2JsonDs = datasourceStream.map(JSON::parseObject)
                .uid("converStr2JsonDs")
                .name("converStr2JsonDs");

        converStr2JsonDs.map(new MaoMergeJsonData()).print("=======>");

        converStr2JsonDs
                .map(JSONObject::toString)
                .sinkTo(KafkaUtils.buildKafkaSink(bootstrapServers, topicName))
                .uid("kafkaSink")
                .name("kafkaSink");

        env.execute("ObusSyncSqlserverOmsSysData2Kafka");

    }

    /**
     * 处理 Kafka 主题：如果存在则删除，然后创建新主题
     */
    private static void handleKafkaTopic(String bootstrapServers, String topicName) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000);

        try (AdminClient adminClient = AdminClient.create(props)) {
            // 检查主题是否存在
            ListTopicsResult listTopicsResult = adminClient.listTopics();
            Set<String> topics = listTopicsResult.names().get();

            if (topics.contains(topicName)) {
                System.out.println("Topic '" + topicName + "' exists, deleting it...");

                // 删除主题
                DeleteTopicsResult deleteResult = adminClient.deleteTopics(Collections.singletonList(topicName));
                deleteResult.all().get(30, TimeUnit.SECONDS);

                System.out.println("Topic '" + topicName + "' deleted successfully");

                // 等待一段时间确保主题被完全删除
                Thread.sleep(2000);
            }

            // 创建主题
            System.out.println("Creating topic '" + topicName + "'...");
            NewTopic newTopic = new NewTopic(topicName, 1, (short) 1); // 1个分区，1个副本
            adminClient.createTopics(Collections.singletonList(newTopic)).all().get(30, TimeUnit.SECONDS);
            System.out.println("Topic '" + topicName + "' created successfully");

        } catch (ExecutionException | InterruptedException e) {
            System.err.println("Error handling Kafka topic: " + e.getMessage());
            e.printStackTrace();
        } catch (Exception e) {
            System.err.println("Unexpected error: " + e.getMessage());
            e.printStackTrace();
        }
    }

}