package com.stream.realtime.lululemon.old;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.ververica.cdc.connectors.postgres.PostgreSQLSource;
import com.ververica.cdc.debezium.DebeziumSourceFunction;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import lombok.SneakyThrows;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.util.Properties;

public class PostgresCDCExaamole {

    @SneakyThrows
    public static void main(String[] args) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 检查点配置
        env.enableCheckpointing(60000); // 60秒间隔
        env.getCheckpointConfig().setCheckpointStorage("file:///D:/Flink_HDFS");
        env.setParallelism(1);

        // PostgreSQL CDC 配置
        Properties debeziumProperties = new Properties();
        debeziumProperties.put("snapshot.mode", "initial");
        debeziumProperties.put("snapshot.fetch.size", "200");
        debeziumProperties.put("slot.name", "flink_pg_cdc_slot");
        debeziumProperties.put("decimal.handling.mode", "double");
        debeziumProperties.put("plugin.name", "pgoutput");

        // 连接超时和重试配置
        debeziumProperties.put("connect.timeout.ms", "10000");
        debeziumProperties.put("connect.backoff.max.delay.ms", "10000");

        // 创建 PostgreSQL CDC Source
        DebeziumSourceFunction<String> postgresSource = PostgreSQLSource.<String>builder()
                .hostname("172.24.56.116")
                .port(5432)
                .database("spider_db")
                .schemaList("public")
                .tableList("public.spider_lululemon_jd_product_dtl")
                .username("postgres")
                .password("Wangjiaxin0325")
                .decodingPluginName("pgoutput")
                .debeziumProperties(debeziumProperties)
                .deserializer(new JsonDebeziumDeserializationSchema())
                .build();

        DataStreamSource<String> dataStreamSource = env.addSource(postgresSource, "_postgres_cdc_source");

        SingleOutputStreamOperator<JSONObject> converStr2JsonDS = dataStreamSource.map(JSON::parseObject)
                .uid("converStr2JsonDS")
                .name("converStr2JsonDS");

        // 打印结果
        converStr2JsonDS.print("PostgreSQL CDC -> ");

        env.execute("public class PostgresCDCExaamole");
    }
}