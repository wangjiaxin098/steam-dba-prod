package com.stream.realtime.lululemon.sql;

import com.stream.common.EnvironmentSettingUtils;
import lombok.SneakyThrows;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;

public class TestFinkSql {
    @SneakyThrows
    public static void main(String[] args) {

        System.setProperty("HADOOP_USER_NAME", "root");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 启用检查点
        env.enableCheckpointing(60000);
        env.getCheckpointConfig().setCheckpointStorage("file:///D:/Flink_HDFS/flink-checkpoints");
        env.setParallelism(1);

        EnvironmentSettingUtils.defaultParameter(env);
        env.setStateBackend(new HashMapStateBackend());

        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        // 1. 创建Kafka源表

        String source_kafka_order_info_ddl = "create table if not exists realtime_v3_oms_order_dtl (\n" +
                "    after ROW<\n" +
                "        id string,\n" +
                "        order_id string,\n" +
                "        user_id string,\n" +
                "        user_name string,\n" +
                "        phone_number string,\n" +
                "        product_link string,\n" +
                "        product_id string,\n" +
                "        color string,\n" +
                "        size string,\n" +
                "        item_id string,\n" +
                "        material string,\n" +
                "        sale_num string,\n" +
                "        sale_amount string,\n" +
                "        total_amount string,\n" +
                "        product_name string,\n" +
                "        is_online_sales string,\n" +
                "        shipping_address string,\n" +
                "        recommendations_product_ids string,\n" +
                "        ds string,\n" +
                "        ts bigint,\n" +
                "        insert_time bigint\n" +
                "    >,\n" +
                "    source ROW<\n" +
                "        version string,\n" +
                "        connector string,\n" +
                "        name string,\n" +
                "        ts_ms bigint,\n" +
                "        snapshot string,\n" +
                "        db string,\n" +
                "        schema string,\n" +
                "        `table` string,\n" +
                "        commit_lsn string\n" +
                "    >,\n" +
                "    op string,\n" +
                "    ts_ms bigint,\n" +
                "    event_time AS CASE \n" +
                "        WHEN after.ts < 100000000000 THEN TO_TIMESTAMP_LTZ(after.ts * 1000, 3) \n" +
                "        ELSE TO_TIMESTAMP_LTZ(after.ts, 3) \n" +
                "    END,\n" +
                "    watermark for event_time as event_time - interval '5' second\n" +
                ")\n" +
                "with (\n" +
                "    'connector' = 'kafka',\n" +
                "    'topic' = 'realtime_v3_order_info',\n" +
                "    'properties.bootstrap.servers'= '172.24.56.116:9092',\n" +
                "    'properties.group.id' = 'order-analysis1',\n" +
                "    'scan.startup.mode' = 'earliest-offset',\n" +
                "    'format' = 'json',\n" +
                "    'json.fail-on-missing-field' = 'false',\n" +
                "    'json.ignore-parse-errors' = 'true'\n" +
                ")";

        env.execute("");

    }
}