package com.stream.realtime.lululemon.sql;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.stream.common.EnvironmentSettingUtils;
import com.stream.realtime.lululemon.func.MaoMergeJsonData;
import com.ververica.cdc.connectors.postgres.PostgreSQLSource;
import com.ververica.cdc.debezium.DebeziumSourceFunction;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import lombok.SneakyThrows;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.util.Properties;

public class ObusSyncPGSqlOmsSysData2Kafka {
    @SneakyThrows
    public static void main(String[] args) {

        System.setProperty("HADOOP_USER_NAME", "root");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 启用检查点并使用本地文件系统（避免 HDFS 依赖问题）
        env.enableCheckpointing(60000); // 60秒间隔

        // 使用本地文件系统而不是 HDFS
        env.getCheckpointConfig().setCheckpointStorage("file:///D:/Flink_HDFS");
        // 设置并行度
        env.setParallelism(1);

        // 可选：禁用检查点（如果不需要容错）
        // env.disableCheckpointing();


        EnvironmentSettingUtils.defaultParameter(env);
        Properties debeziumProperties = new Properties();
        debeziumProperties.put("snapshot.mode", "initial");
        debeziumProperties.put("database.history.store.only.monitored.tables.ddl", "true");
        debeziumProperties.put("snapshot.locking.mode", "none");
        debeziumProperties.put("snapshot.fetch.size", 200);


//        SqlServerSource

        DebeziumSourceFunction<String> postgresSource = PostgreSQLSource.<String>builder()
                .hostname("172.24.56.116")
                .port(5432)
                .database("spider_db")
                .schemaList("public")
                .tableList("public.spider_lululemon_jd_product_dtl", "public.spider_lululemon_jd_product_info")
                .username("postgres")
                .password("Wangjiaxin0325")
                .decodingPluginName("pgoutput")
                .debeziumProperties(debeziumProperties)
                .deserializer(new JsonDebeziumDeserializationSchema())
                .build();

        DataStreamSource<String> datasourceStream = env.addSource(postgresSource);

        SingleOutputStreamOperator<JSONObject> converStr2JsonDs = datasourceStream.map(JSON::parseObject)
                .uid("converStr2JsonDs")
                .name("converStr2JsonDs");



        converStr2JsonDs.map(new MaoMergeJsonData()).print("=======>");





        env.execute("ObusSyncPGSqlOmsSysData2Kafka");





    }
}
