package com.stream.realtime.lululemon.old;

import lombok.SneakyThrows;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import java.time.ZoneId;

public class FlinkTestSql {
    @SneakyThrows
    public static void main(String[] args) {
        System.setProperty("HADOOP_USER_NAME", "root");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10000);
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5000);

        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        tEnv.getConfig().setLocalTimeZone(ZoneId.of("Asia/Shanghai"));

        String sourceKafkaDDL =
                "CREATE TABLE IF NOT EXISTS t_kafka_oms_order_info (\n" +
                        "  id BIGINT,\n" +
                        "  order_id STRING,\n" +
                        "  user_id STRING,\n" +
                        "  user_name STRING,\n" +
                        "  phone_number STRING,\n" +
                        "  product_link STRING,\n" +
                        "  product_id STRING,\n" +
                        "  color STRING,\n" +
                        "  size STRING,\n" +
                        "  item_id STRING,\n" +
                        "  material STRING,\n" +
                        "  sale_num STRING,\n" +
                        "  sale_amount STRING,\n" +
                        "  total_amount STRING,\n" +
                        "  product_name STRING,\n" +
                        "  is_online_sales STRING,\n" +
                        "  shipping_address STRING,\n" +
                        "  recommendations_product_ids STRING,\n" +
                        "  ds STRING,\n" +
                        "  ts BIGINT,\n" +
                        "  ts_ms AS CASE \n" +
                        "      WHEN ts < 100000000000 THEN TO_TIMESTAMP_LTZ(ts * 1000, 3)\n" +
                        "      ELSE TO_TIMESTAMP_LTZ(ts, 3)\n" +
                        "  END,\n" +
                        "  insert_time STRING,\n" +
                        "  table_name STRING,\n" +
                        "  op STRING,\n" +
                        "  WATERMARK FOR ts_ms AS ts_ms - INTERVAL '5' SECOND\n" +
                        ")\n" +
                        "WITH (\n" +
                        "  'connector' = 'kafka',\n" +
                        "  'topic' = 'realtime_v3_order_info',\n" +
                        "  'properties.bootstrap.servers' = '172.24.56.116:9092',\n" +
                        "  'properties.group.id' = 'order-analysis1',\n" +
                        "  'scan.startup.mode' = 'earliest-offset',\n" +
                        "  'format' = 'json',\n" +
                        "  'json.fail-on-missing-field' = 'false',\n" +
                        "  'json.ignore-parse-errors' = 'true'\n" +
                        ")";
        tEnv.executeSql(sourceKafkaDDL);
        System.out.println("Kafka 源表创建成功");


        tEnv.executeSql("CREATE DATABASE IF NOT EXISTS spider_db");
        System.out.println("数据库 spider_db 创建成功");

        String dorisSinkDDL =
                "CREATE TABLE IF NOT EXISTS spider_db.order_analysis_results (\n" +
                        "    ds DATE,\n" +
                        "    window_start TIMESTAMP(3),\n" +
                        "    window_end TIMESTAMP(3),\n" +
                        "    gmv DECIMAL(20,2),\n" +
                        "    top5_products STRING\n" +
                        ") WITH (\n" +
                        "    'connector' = 'doris',\n" +
                        "    'fenodes' = '172.24.56.116:8030',\n" +
                        "    'table.identifier' = 'spider_db.order_analysis_results',\n" +
                        "    'username' = 'root',\n" +
                        "    'password' = '123456',\n" +
                        "    'sink.label-prefix' = 'order_analysis_" + System.currentTimeMillis() + "',\n" +
                        "    'sink.buffer-flush.max-rows' = '100',\n" +
                        "    'sink.buffer-flush.interval' = '1000',\n" +
                        "    'sink.properties.format' = 'json',\n" +
                        "    'sink.properties.read_json_by_line' = 'true'\n" +
                        ")";
        tEnv.executeSql(dorisSinkDDL);
        System.out.println("Doris Sink表创建成功");

        String computeGMVSQL =
                "INSERT INTO spider_db.order_analysis_results\n" +
                        "WITH base_t AS (\n" +
                        "    SELECT \n" +
                        "        TRIM(REPLACE(product_id, '\\n', ' ')) AS clean_product_id,\n" +
                        "        CAST(total_amount AS DECIMAL(18,2)) AS total_amount,\n" +
                        "        ts_ms\n" +
                        "    FROM t_kafka_oms_order_info\n" +
                        "),\n" +
                        "win_product_gmv AS (\n" +
                        "    SELECT \n" +
                        "        window_start,\n" +
                        "        window_end,\n" +
                        "        clean_product_id,\n" +
                        "        SUM(total_amount) AS product_gmv\n" +
                        "    FROM TABLE(\n" +
                        "        CUMULATE(\n" +
                        "            TABLE base_t,\n" +
                        "            DESCRIPTOR(ts_ms),\n" +
                        "            INTERVAL '10' MINUTES,\n" +
                        "            INTERVAL '1' DAY\n" +
                        "        )\n" +
                        "    )\n" +
                        "    GROUP BY window_start, window_end, clean_product_id\n" +
                        "),\n" +
                        "top5_product AS (\n" +
                        "    SELECT *,\n" +
                        "           ROW_NUMBER() OVER(\n" +
                        "               PARTITION BY window_start, window_end\n" +
                        "               ORDER BY product_gmv DESC\n" +
                        "           ) AS rn\n" +
                        "    FROM win_product_gmv\n" +
                        "),\n" +
                        "win_agg AS (\n" +
                        "    SELECT \n" +
                        "        window_start,\n" +
                        "        window_end,\n" +
                        "        CAST(DATE_FORMAT(window_start, 'yyyy-MM-dd') AS DATE) AS ds,\n" +
                        "        SUM(product_gmv) AS gmv\n" +
                        "    FROM win_product_gmv\n" +
                        "    GROUP BY window_start, window_end\n" +
                        ")\n" +
                        "SELECT \n" +
                        "    w.ds,\n" +
                        "    w.window_start,\n" +
                        "    w.window_end,\n" +
                        "    w.gmv,\n" +
                        "    LISTAGG(r.clean_product_id, ',') AS top5_products\n" +
                        "FROM win_agg w\n" +
                        "LEFT JOIN top5_product r\n" +
                        "    ON w.window_start = r.window_start\n" +
                        "   AND w.window_end = r.window_end\n" +
                        "WHERE r.rn <= 5\n" +
                        "GROUP BY w.ds, w.window_start, w.window_end, w.gmv";

        tEnv.executeSql(computeGMVSQL);
        System.out.println("Doris Sink表数据插入成功");
    }
}
