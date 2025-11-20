package com.stream.realtime.lululemon.old;

import lombok.SneakyThrows;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import java.time.LocalDate;
import java.time.ZoneId;

public class FlkLuluLemonOrderMetricCalculate {

    @SneakyThrows
    public static void main(String[] args) {

        System.setProperty("HADOOP_USER_NAME","root");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        env.enableCheckpointing(10000);
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5000);

        StreamTableEnvironment tenv = StreamTableEnvironment.create(env);

        tenv.getConfig().getConfiguration().setString("table.local-time-zone", "Asia/Shanghai");
        tenv.getConfig().getConfiguration().setString("table.exec.source.idle-timeout", "30 s");
        tenv.getConfig().getConfiguration().setString("taskmanager.memory.task.off-heap.size", "512mb");
        tenv.getConfig().getConfiguration().setString("taskmanager.memory.managed.size", "1gb");
        tenv.getConfig().getConfiguration().setString("table.exec.resource.default-parallelism", "1");
        tenv.getConfig().getConfiguration().setString("table.exec.window-agg.buffer-size-limit", "500000");
        tenv.getConfig().getConfiguration().setString("table.exec.mini-batch.enabled", "true");
        tenv.getConfig().getConfiguration().setString("table.exec.mini-batch.allow-latency", "5 s");
        tenv.getConfig().getConfiguration().setString("table.exec.mini-batch.size", "5000");

        System.setProperty("XX:ReservedCodeCacheSize", "512m");


        ZoneId sh = ZoneId.of("Asia/Shanghai");
        long today0Millis = LocalDate.now(ZoneId.of("Asia/Shanghai")).atStartOfDay(sh).toInstant().toEpochMilli();

        String ddlKafkaOmsOrderInfo = String.format("create table if not exists kafka_oms_order_dtl (                           \n" +
                "    id bigint,                                                                                                     \n" +
                "    order_id string,                                                                                               \n" +
                "    user_id string,                                                                                                \n" +
                "    user_name string,                                                                                              \n" +
                "    phone_number string,                                                                                           \n" +
                "    product_link string,                                                                                           \n" +
                "    product_id string,                                                                                             \n" +
                "    color string,                                                                                                  \n" +
                "    size string,                                                                                                   \n" +
                "    item_id string,                                                                                                \n" +
                "    material string,                                                                                               \n" +
                "    sale_num string,                                                                                               \n" +
                "    sale_amount string,                                                                                            \n" +
                "    total_amount string,                                                                                           \n" +
                "    product_name string,                                                                                           \n" +
                "    is_online_sales string,                                                                                        \n" +
                "    shipping_address string,                                                                                       \n" +
                "    recommendations_product_ids  string,                                                                           \n" +
                "    ds  string,                                                                                                    \n" +
                "    ts bigint,                                                                                                     \n" +
                "    ts_ms as case when ts < 100000000000 then to_timestamp_ltz(ts * 1000, 3) else to_timestamp_ltz(ts, 3) end,     \n" +
                "    insert_time string,                                                                                            \n" +
                "    table_name string,                                                                                             \n" +
                "    op string,                                                                                                     \n" +
                "    proc_time as proctime(),                                                                                       \n" +
                "    watermark for ts_ms as ts_ms - interval '5' second                                                             \n" +
                ")                                                                                                                  \n" +
                "with (                                                                                                             \n" +
                "    'connector' = 'kafka',                                                                                         \n" +
                "    'topic' = 'realtime_v3_order_info',                                                                            \n" +
                "    'properties.bootstrap.servers'= '172.24.56.116:9092',                                               \n" +
                "    'properties.group.id' = 'order-analysis1',                                                                     \n" +
                "    'scan.startup.mode' = 'timestamp',                                                                             \n" +
                "    'scan.startup.timestamp-millis' = '%d',                                                                        \n" +
                "    'format' = 'json',                                                                                             \n" +
                "    'json.fail-on-missing-field' = 'false',                                                                        \n" +
                "    'json.ignore-parse-errors' = 'true'                                                                            \n" +
                ");",today0Millis);

        String dorisSinkDDL = String.format(
                "CREATE TABLE IF NOT EXISTS order_analysis_results (                                                  \n" +
                        "    ds DATE,                                                                                               \n" +
                        "    window_start STRING,                                                                                   \n" +
                        "    window_end STRING,                                                                                     \n" +
                        "    gmv DECIMAL(18,2),                                                                                 \n" +
                        "    top5_products STRING,                                                                               \n" +
                        "    PRIMARY KEY (ds, window_start, window_end) NOT ENFORCED                                                \n" +
                        ") WITH (                                                                                                   \n" +
                        "    'connector' = 'doris',                                                                                 \n" +
                        "    'fenodes' = '172.24.56.116:8030',                                                                     \n" +
                        "    'table.identifier' = 'spider_db.order_analysis_results',                                           \n" +
                        "    'username' = 'root',                                                                                   \n" +
                        "    'password' = '123456',                                                                                       \n" +
                        "    'sink.label-prefix' = 'lululemon_gmv_%d',                                                              \n" +
                        "    'sink.enable-2pc' = 'true',                                                                            \n" +
                        "    'sink.properties.format' = 'json',                                                                     \n" +
                        "    'sink.properties.read_json_by_line' = 'true'                                                           \n" +
                        ")", System.currentTimeMillis());


        tenv.executeSql(ddlKafkaOmsOrderInfo);
        tenv.executeSql(dorisSinkDDL);

        String compute0ToCurrentDaySaleAmountGMV = " "
                + "WITH base_t AS ( "
                + "    SELECT "
                + "        TRIM(REPLACE(product_id, '\\n', '')) AS clean_product_id, "
                + "        CAST(total_amount AS DECIMAL(18,2)) AS total_amount, "
                + "        ts_ms "
                + "    FROM kafka_oms_order_dtl "
                + "), "
                + "window_product_gmv AS ( "
                + "    SELECT "
                + "        window_start, "
                + "        window_end, "
                + "        clean_product_id, "
                + "        SUM(total_amount) AS product_gmv "
                + "    FROM TABLE( "
                + "        CUMULATE(TABLE base_t, DESCRIPTOR(ts_ms), INTERVAL '10' MINUTES, INTERVAL '1' DAY) "
                + "    ) "
                + "    GROUP BY window_start, window_end, clean_product_id "
                + "), "
                + "ranked_products AS ( "
                + "    SELECT "
                + "        window_start, "
                + "        window_end, "
                + "        clean_product_id, "
                + "        product_gmv, "
                + "        ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY product_gmv DESC) AS rn "
                + "    FROM window_product_gmv "
                + "), "
                + "win_agg AS ( "
                + "    SELECT "
                + "        window_start, "
                + "        window_end, "
                + "        CAST(DATE_FORMAT(window_start, 'yyyy-MM-dd') AS DATE) AS ds, "
                + "        SUM(product_gmv) AS gmv, "
                + "        LISTAGG(clean_product_id, ',') AS gmv_ids "
                + "    FROM window_product_gmv "
                + "    GROUP BY window_start, window_end "
                + ") "
                + "SELECT "
                + "    w.ds, "
                + "    DATE_FORMAT(w.window_start, 'yyyy-MM-dd HH:mm:ss') AS window_start, "
                + "    DATE_FORMAT(w.window_end, 'yyyy-MM-dd HH:mm:ss') AS window_end, "
                + "    CAST(w.gmv AS DECIMAL(18,2)) AS gmv, "
                + "    LISTAGG(r.clean_product_id, ',') AS top5_product_ids "
                + "FROM win_agg w "
                + "LEFT JOIN ranked_products r "
                + "    ON w.window_start = r.window_start "
                + "    AND w.window_end = r.window_end "
                + "WHERE r.rn <= 5 "
                + "GROUP BY w.ds, w.window_start, w.window_end, w.gmv, w.gmv_ids;";


        tenv.executeSql("insert into order_analysis_results " + compute0ToCurrentDaySaleAmountGMV);

        tenv.executeSql(compute0ToCurrentDaySaleAmountGMV).print();
    }
}