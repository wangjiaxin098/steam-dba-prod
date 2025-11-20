package com.stream.realtime.lululemon.API;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.stream.common.EnvironmentSettingUtils;
import com.stream.realtime.lululemon.API.func.*;
import lombok.SneakyThrows;
import org.apache.doris.flink.cfg.DorisExecutionOptions;
import org.apache.doris.flink.cfg.DorisOptions;
import org.apache.doris.flink.sink.DorisSink;
import org.apache.doris.flink.sink.writer.serializer.SimpleStringSerializer;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.TimeCharacteristic;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

import static com.mysql.cj.util.TimeUtil.DATE_FORMATTER;

public class ObusSyncLogETL {

    private static long historyStartMillis() {
        return LocalDate.of(2024, 10, 25)
                .atStartOfDay(ZoneOffset.ofHours(8))
                .toInstant()
                .toEpochMilli();
    }

    private static final String KAFKA_BOOTSTRAP_SERVERS = "172.24.56.116:9092";
    private static final String KAFKA_LOG_TOPIC = "realtime_v3_logs";

    // 定义页面类型
    private static final List<String> LOG_WEB_PAGE = Arrays.asList(
            "login", "home", "product_list", "product_detail", "search", "payment"
    );

    @SneakyThrows
    public static void main(String[] args) {

        // 设置 Flink 使用中国时区
        System.setProperty("user.timezone", "Asia/Shanghai");
        TimeZone.setDefault(TimeZone.getTimeZone("Asia/Shanghai"));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 设置流时区
        env.setStreamTimeCharacteristic(TimeCharacteristic.EventTime);


//        env.getConfig().setAutoWatermarkInterval(1000);
        env.enableCheckpointing(30000);

        // 使用本地文件系统作为检查点存储
        env.getCheckpointConfig().setCheckpointStorage("file:///tmp/flink-checkpoints");
        env.setParallelism(1); // 为了历史数据处理，先设置为1

        // 简化环境设置，移除 HDFS 依赖
        EnvironmentSettingUtils.defaultParameterLocal(env); // 需要修改这个工具类

        env.setStateBackend(new HashMapStateBackend());

        // 创建 KafkaSource - 从最早开始消费历史数据
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers(KAFKA_BOOTSTRAP_SERVERS)
                .setTopics(KAFKA_LOG_TOPIC)
                .setGroupId("obus-sync-log-etl-group")
                .setStartingOffsets(OffsetsInitializer.earliest()) // 消费所有历史数据
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> kafkaStream = env.fromSource(
                kafkaSource,
                WatermarkStrategy.noWatermarks(),
                "Kafka Source"
        );

        // 将字符串转换为JsonObject
        SingleOutputStreamOperator<JsonObject> converStr2JsonDs = kafkaStream.map(new MapFunction<String, JsonObject>() {
            @Override
            public JsonObject map(String value) throws Exception {
                try {
                    JsonElement jsonElement = JsonParser.parseString(value);
                    if (jsonElement.isJsonObject()) {
                        return jsonElement.getAsJsonObject();
                    }
                } catch (Exception e) {
                    System.err.println("JSON解析错误: " + e.getMessage() + ", 原始数据: " + value);
                }
                return null;
            }
        }).returns(Types.GENERIC(JsonObject.class));

        // 过滤掉null值
        SingleOutputStreamOperator<JsonObject> filteredJson = converStr2JsonDs.filter(json -> json != null);

        // 添加时间戳和水印
        SingleOutputStreamOperator<JsonObject> withTimestamps = filteredJson
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<JsonObject>forBoundedOutOfOrderness(Duration.ofMinutes(10))
                                .withTimestampAssigner((event, timestamp) -> {
                                    if (event.has("ts") && !event.get("ts").isJsonNull()) {
                                        long ts = event.get("ts").getAsLong();
                                        // 处理时间戳精度
                                        if (ts < 10_000_000_000L) {
                                            return ts * 1000L; // 秒转毫秒
                                        } else {
                                            return ts; // 毫秒
                                        }
                                    }
                                    return System.currentTimeMillis();
                                })
                );

        // 1. 统计每个页面的总体访问量
        DataStream<Tuple3<String, String, Long>> dailyPageViews =
                DailyPageView.getDailyPageViews(withTimestamps, LOG_WEB_PAGE);

        // 打印页面访问量结果
//        dailyPageViews.print("每日页面访问量");

        // 将页面访问量写入 Doris
        dailyPageViews.addSink(DorisSinkUtil.createPageViewStatsSink())
                .name("PageViewStats To Doris")
                .setParallelism(1);


        // 2. 统计每天TOP10搜索词
        DataStream<List<Tuple2<String, Long>>> top10Keywords =
                Top10KeyWork.getTop10Keywords(withTimestamps);

        // 打印TOP10搜索词结果
//        top10Keywords.print("每日TOP10搜索词");

        // 将TOP10搜索词写入 Doris
        top10Keywords.flatMap((List<Tuple2<String, Long>> list, Collector<Tuple3<String, String, Long>> out) -> {
                    String currentDate = LocalDate.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd"));
                    for (Tuple2<String, Long> tuple : list) {
                        out.collect(new Tuple3<>(currentDate, tuple.f0, tuple.f1));
                    }
                }).returns(Types.TUPLE(Types.STRING, Types.STRING, Types.LONG))
                .addSink(DorisSinkUtil.createKeywordStatsSink())
                .name("Top10Keywords To Doris")
                .setParallelism(1);



        // 3. 历史天 + 当天 登陆区域的全国热力情况(按省份城市统计)
        DataStream<String> provinceCityHeatMap =
                ProvinceCityHeatMap.getProvinceCityHeatMap(withTimestamps);

        // 打印热力图结果
        provinceCityHeatMap.print("全国省份城市热力图");

        // 将热力图数据写入 Doris
        DataStream<Tuple5<String, String, String, Long, String>> provinceCityHeatMapForDoris =
                ProvinceCityHeatMap.getProvinceCityHeatMapForDoris(withTimestamps);

        // 打印Tuple格式的热力图数据（用于调试）
//        provinceCityHeatMapForDoris.print("热力图Doris格式数据");

        // 将热力图数据写入 Doris
        provinceCityHeatMapForDoris
                .addSink(DorisSinkUtil.createLocationHeatmapSink())
                .name("LocationHeatmap To Doris")
                .setParallelism(1);



        // 4. 历史天 + 当天 路径分析
        DataStream<List<Tuple2<String, Long>>> userPathAnalysis =
                UserPathAnalysis.getUserPathAnalysis(withTimestamps);

        // 打印路径分析结果（简洁版本）
//        userPathAnalysis.print("用户路径分析");

        // 将用户路径分析写入 Doris
        userPathAnalysis.flatMap((List<Tuple2<String, Long>> list, Collector<Tuple3<String, String, Long>> out) -> {
                    String currentDate = LocalDate.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd"));
                    for (Tuple2<String, Long> tuple : list) {
                        out.collect(new Tuple3<>(currentDate, tuple.f0, tuple.f1));
                    }
                }).returns(Types.TUPLE(Types.STRING, Types.STRING, Types.LONG))
                .addSink(DorisSinkUtil.createUserPathAnalysisSink())
                .name("UserPathAnalysis To Doris")
                .setParallelism(1);


        // 5. 用户设备统计
        DataStream<List<Tuple4<String, String, String, Long>>> deviceBrandStatsWithPlatform =
                UserDeviceStats.getDailyDeviceBrandStatsWithPlatform(withTimestamps);

        // 打印设备品牌统计结果（带平台信息）
//        deviceBrandStatsWithPlatform.map(stats -> {
//            StringBuilder sb = new StringBuilder("设备品牌统计(带平台)> ");
//            for (Tuple4<String, String, String, Long> stat : stats) {
//                String platformDisplay = "ios".equals(stat.f1) ? "iPhone" : "Android";
//                sb.append(String.format("(%s,%d,%s) ", stat.f2, stat.f3, platformDisplay));
//            }
//            return sb.toString();
//        }).print();


        // 将设备品牌统计写入 Doris（新的表结构）
        deviceBrandStatsWithPlatform.flatMap(
                        (List<Tuple4<String, String, String, Long>> list,
                         Collector<Tuple4<String, String, String, Long>> out) -> {
                            for (Tuple4<String, String, String, Long> tuple : list) {
                                out.collect(tuple);
                            }
                        }).returns(Types.TUPLE(Types.STRING, Types.STRING, Types.STRING, Types.LONG))
                .addSink(DorisSinkUtil.createDeviceStatsWithPlatformSink())
                .name("DeviceStats With Platform To Doris")
                .setParallelism(1);



        // 6. 用户画像分析
//        DataStream<String> userProfileForES = UserBehaviorAnalysis.generateUserProfileForES(withTimestamps);
//
//        // 打印用户画像 JSON 结果
//        userProfileForES.print("用户画像JSON");
//
//        // 将用户画像数据写入ES - 使用修复后的Sink
//        userProfileForES.addSink(ElasticsearchSinkUtils.createUserProfileSink())
//                .name("UserProfile To ES")
//                .setParallelism(1);


//         执行任务
        env.execute("Obus Sync Log ETL Job - Local Mode");
    }
}