package com.stream.realtime.lululemon.sql;

import com.stream.common.EnvironmentSettingUtils;
import lombok.SneakyThrows;
import org.apache.flink.contrib.streaming.state.RocksDBStateBackend;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import java.time.LocalDate;
import java.time.ZoneId;

public class T {
    @SneakyThrows
    public static void main(String[] args) {

        System.setProperty("HADOOP_USER_NAME","root");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        EnvironmentSettingUtils.defaultParameter(env);
        StreamTableEnvironment tenv = StreamTableEnvironment.create(env);

        tenv.getConfig().getConfiguration().setString("table.local-time-zone", "Asia/Shanghai");
        tenv.getConfig().getConfiguration().setString("table.exec.source.idle-timeout", "30 s");

        ZoneId sh = ZoneId.of("Asia/Shanghai");
        long today0Millis = LocalDate.now(ZoneId.of("Asia/Shanghai")).atStartOfDay(sh).toInstant().toEpochMilli();

        String ddl_kafka_oms_order_info =
                "create table if not exists realtime_v3_oms_order_dtl (\n" +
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
                        "    'properties.bootstrap.servers' = '172.24.56.116:9092',\n" +
                        "    'properties.group.id' = 'order-analysis-t-debug',\n" +  // 使用新的group.id
                        "    'scan.startup.mode' = 'earliest-offset',\n" +
                        "    'format' = 'json',\n" +
                        "    'json.fail-on-missing-field' = 'false',\n" +
                        "    'json.ignore-parse-errors' = 'true'\n" +
                        ")";

        tenv.executeSql(ddl_kafka_oms_order_info);

        String dorisSinkDDL = "CREATE TABLE IF NOT EXISTS order_analysis_results (\n" +
                "    ds DATE,\n" +  // 改为 DATE 类型
                "    window_start TIMESTAMP(3),\n" +
                "    window_end TIMESTAMP(3),\n" +
                "    gmv DECIMAL(18,2),\n" +
                "    order_ids STRING,\n" +
                "    top5_product_ids STRING\n" +
                ") WITH (\n" +
                "    'connector' = 'doris',\n" +
                "    'fenodes' = '172.24.56.116:8030',\n" +
                "    'table.identifier' = 'spider_db.order_analysis_results',\n" +
                "    'username' = 'root',\n" +
                "    'password' = '123456',\n" +
                "    'sink.label-prefix' = 'order_analysis_" + System.currentTimeMillis() + "',\n" +
                "    'sink.buffer-count' = '4',\n" +
                "    'sink.buffer-size' = '65536',\n" +
                "    'sink.max-retries' = '3',\n" +
                "    'sink.buffer-flush.interval' = '1000',\n" +
                "    'sink.buffer-flush.max-rows' = '100',\n" +
                "    'sink.enable-2pc' = 'false',\n" +
                "    'sink.properties.format' = 'json',\n" +
                "    'sink.properties.read_json_by_line' = 'true'\n" +
                ")";

        tenv.executeSql(dorisSinkDDL);

        TableResult result = tenv.executeSql(
                "INSERT INTO order_analysis_results\n" +
                        "SELECT \n" +
                        "    CAST(DATE_FORMAT(window_start, 'yyyy-MM-dd') AS DATE) AS ds, \n" +
                        "    CAST(window_start AS TIMESTAMP(3)) AS window_start, \n" +
                        "    CAST(window_end AS TIMESTAMP(3)) AS window_end, \n" +
                        "    CAST(SUM(product_gmv) AS DECIMAL(18,2)) AS gmv, \n" +
                        "    listagg(clean_id, ',') AS order_ids, \n" +               // 改为使用id
                        "    listagg(clean_product_id, ',') AS top5_product_ids \n" + // 保持使用product_id
                        "FROM (\n" +
                        "    with base_t as (                                                                                                   \n" +
                        "        select                                                                                                         \n" +
                        "            trim(replace(after.product_id, '\\n', '')) as clean_product_id,                                            \n" +
                        "            trim(replace(after.id, '\\n', '')) as clean_id,                                                            \n" +  // 新增：清理id
                        "            cast(after.total_amount as decimal(18,2)) as total_amount,                                                 \n" +
                        "            event_time                                                                                                 \n" +
                        "        from realtime_v3_oms_order_dtl                                                                                 \n" +
                        "        where CAST(event_time AS DATE) IN (                                                                            \n" +
                        "            DATE '2025-10-27',                                                                                         \n" +
                        "            DATE '2025-10-28',                                                                                         \n" +
                        "            DATE '2025-10-29',                                                                                         \n" +
                        "            DATE '2025-10-30'                                                                                          \n" +
                        "        )                                                                                                              \n" +
                        "    ),                                                                                                                 \n" +
                        "    win_product_agg as (                                                                                               \n" +
                        "        select                                                                                                         \n" +
                        "            window_start,                                                                                              \n" +
                        "            window_end,                                                                                                \n" +
                        "            clean_product_id,                                                                                          \n" +
                        "            clean_id,                                                                                                  \n" +  // 新增：包含id
                        "            sum(total_amount) as product_gmv                                                                           \n" +
                        "        from table(                                                                                                    \n" +
                        "            cumulate(                                                                                                  \n" +
                        "                table base_t,                                                                                          \n" +
                        "                descriptor(event_time),                                                                                \n" +
                        "                interval '10' minutes,                                                                                 \n" +
                        "                interval '1' day                                                                                       \n" +
                        "            )                                                                                                          \n" +
                        "        )                                                                                                              \n" +
                        "        group by window_start, window_end, clean_product_id, clean_id                                                  \n" +  // 新增group by id
                        "    ),                                                                                                                 \n" +
                        "    top5_products as (                                                                                                 \n" +
                        "        select window_start,                                                                                           \n" +
                        "               window_end,                                                                                             \n" +
                        "               clean_product_id,                                                                                       \n" +
                        "               clean_id,                                                                                               \n" +  // 新增：包含id
                        "               product_gmv                                                                                             \n" +
                        "        from (                                                                                                         \n" +
                        "            select *,                                                                                                  \n" +
                        "                   row_number() over (                                                                                 \n" +
                        "                       partition by window_start, window_end                                                           \n" +
                        "                       order by product_gmv desc                                                                       \n" +
                        "                   ) as rn                                                                                             \n" +
                        "            from win_product_agg                                                                                       \n" +
                        "        )                                                                                                              \n" +
                        "        where rn <= 5                                                                                                  \n" +
                        "    )                                                                                                                  \n" +
                        "    select window_start, window_end, clean_product_id, clean_id, product_gmv \n" +  // 新增：包含id
                        "    from top5_products\n" +
                        ") t\n" +
                        "GROUP BY window_start, window_end;"
        );

        System.out.println("Doris Sink Job Started...");
        System.out.println("Check Doris table for results...");
        System.out.println("Job is running, press Ctrl+C to stop...");

        // 关键修改：使用 await() 让流作业持续运行
        try {
            result.await();  // 这会阻塞主线程，让Flink作业持续运行
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}