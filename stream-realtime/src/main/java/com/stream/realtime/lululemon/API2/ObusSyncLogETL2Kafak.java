package com.stream.realtime.lululemon.API2;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.stream.realtime.lululemon.API2.Func.KeyWordTop10Func;
import com.stream.realtime.lululemon.API2.Func.PageViewCountAggregate;
import com.stream.realtime.lululemon.API2.Func.RegionHeatMapProcessor;
import com.stream.realtime.lululemon.API2.utis.Flink2KafkaSourceUtis;
import com.stream.realtime.lululemon.API2.utis.WithWatermarkDa;
import lombok.SneakyThrows;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

import java.sql.Timestamp;
import java.time.Duration;

public class ObusSyncLogETL2Kafak {
    @SneakyThrows
    public static void main(String[] args) {

         StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 设置时区
        System.setProperty("user.timezone", "Asia/Shanghai");
        java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("Asia/Shanghai"));
        env.getConfig().setAutoWatermarkInterval(1000);

        System.setProperty("HADOOP_USER_NAME", "root");
        env.enableCheckpointing(60000);
        env.getCheckpointConfig().setCheckpointStorage("file:///D:/Flink_HDFS/flink-checkpoints");
        env.setParallelism(1);

        // Kafka数据源
        KafkaSource<String> kafkaSource = Flink2KafkaSourceUtis.createKafkaSource();
        DataStreamSource<String> kafkaSourceDa = env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "kafkaSourceDa");

        SingleOutputStreamOperator<JSONObject> kafkaStr2Json = kafkaSourceDa.map(JSON::parseObject)
                .uid("kafkaStr2Json")
                .name("kafkaStr2Json");

        // 水位线
        SingleOutputStreamOperator<JSONObject> datatransformation = WithWatermarkDa.addWatermark(kafkaStr2Json, "ts", Duration.ofSeconds(5));

        // 1. 历史天 + 当天 每个页面的总体访问量
        SingleOutputStreamOperator<Tuple3<String, String, Long>> pageViewCount = datatransformation
                .keyBy(json -> json.getString("log_type"))
                .window(TumblingEventTimeWindows.of(Time.days(1)))
                .process(new PageViewCountAggregate())
                .uid("pageViewCount")
                .name("pageViewCount");
//        pageViewCount.print();

        // 2. 历史天 + 当天 共计搜索词TOP10(每天的词云)
        SingleOutputStreamOperator<JSONObject> keyTop10 = datatransformation
                .windowAll(TumblingEventTimeWindows.of(Time.days(1)))
                .process(new KeyWordTop10Func())
                .uid("keyTop10")
                .name("keyTop10");
        keyTop10.print("搜索词TOP10===>");




// 3. 历史天 + 当天 登陆区域的全国热力情况(每个地区的访问值)
        SingleOutputStreamOperator<JSONObject> regionHeatMap = RegionHeatMapProcessor.processRegionHeatMap(datatransformation);
        regionHeatMap.print("区域访问统计===>");

// 将区域统计数据写入Doris用于报表 - 包含城市和运营商
        writeToDorisForReport(regionHeatMap);


        env.execute("ObusSyncLogETL2Kafak");
    }

    /**
     * 将区域统计数据写入Doris用于报表 - 简化打印版本
     */
    private static void writeToDorisForReport(SingleOutputStreamOperator<JSONObject> regionHeatMap) {
        String insertSQL = "INSERT INTO province_visit_report (stat_date, province_name, city_name, isp_type, total_visits, update_time) VALUES (?, ?, ?, ?, ?, ?)";

        SinkFunction<JSONObject> dorisSink = JdbcSink.sink(
                insertSQL,
                (statement, json) -> {
                    statement.setString(1, json.getString("stat_date"));
                    statement.setString(2, json.getString("province_name"));
                    statement.setString(3, json.getString("city_name"));
                    statement.setString(4, json.getString("isp_type"));
                    statement.setLong(5, json.getLong("total_visits"));
                    statement.setTimestamp(6, new Timestamp(System.currentTimeMillis()));

                    // 简化打印
                    System.out.println("插入Doris: " +
                            json.getString("stat_date") + " | " +
                            json.getString("province_name") + " | " +
                            json.getString("city_name") + " | " +
                            json.getString("isp_type") + " | " +
                            json.getLong("total_visits"));
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(1000)
                        .withBatchIntervalMs(5000)
                        .withMaxRetries(3)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl("jdbc:mysql://172.24.56.116:9030/spider_db")
                        .withDriverName("com.mysql.cj.jdbc.Driver")
                        .withUsername("root")
                        .withPassword("123456")
                        .build()
        );

        // 简化打印
        SingleOutputStreamOperator<JSONObject> printStream = regionHeatMap
                .map(value -> {
                    System.out.println("准备写入Doris - " +
                            "日期:" + value.getString("stat_date") +
                            ", 省份:" + value.getString("province_name") +
                            ", 城市:" + value.getString("city_name") +
                            ", 运营商:" + value.getString("isp_type") +
                            ", 访问量:" + value.getLong("total_visits"));
                    return value;
                })
                .uid("printDorisData")
                .name("printDorisData");

        printStream
                .addSink(dorisSink)
                .uid("dorisReportSink")
                .name("dorisReportSink");

        System.out.println("Doris报表数据写入配置完成");
    }
}