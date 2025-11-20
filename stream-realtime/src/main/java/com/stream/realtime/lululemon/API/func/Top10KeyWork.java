package com.stream.realtime.lululemon.API.func;

import com.google.gson.JsonObject;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

public class Top10KeyWork {

    private static final DateTimeFormatter DATE_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneId.of("Asia/Shanghai"));

    /**
     * 获取每日TOP10搜索词
     */
    public static DataStream<List<Tuple2<String, Long>>> getTop10Keywords(DataStream<JsonObject> withTimestamps) {

        // 统计每个关键词每天的搜索次数
        DataStream<Tuple3<String, String, Long>> dailyKeywordCounts = withTimestamps
                .filter(value -> {
                    String logType = getLogType(value);
                    return "search".equals(logType);
                })
                .flatMap((FlatMapFunction<JsonObject, Tuple3<String, String, Long>>) (value, out) -> {
                    if (value.has("keywords") && value.get("keywords").isJsonArray()) {
                        String date = getDateFromTimestamp(value.get("ts").getAsLong());
                        value.getAsJsonArray("keywords").forEach(keyword -> {
                            String keywordStr = keyword.getAsString();
                            if (keywordStr != null && !keywordStr.trim().isEmpty()) {
                                out.collect(Tuple3.of(date, keywordStr.trim(), 1L));
                            }
                        });
                    }
                })
                .returns(Types.TUPLE(Types.STRING, Types.STRING, Types.LONG))
                .keyBy(0, 1)  // 按日期和关键词分组
                .window(TumblingEventTimeWindows.of(Time.days(1)))  // 按天窗口
                .sum(2);  // 统计每天每个关键词的搜索次数

        // 获取每天TOP10搜索词
        DataStream<List<Tuple2<String, Long>>> top10Keywords = dailyKeywordCounts
                .keyBy(0)  // 按日期分组
                .window(TumblingEventTimeWindows.of(Time.days(1)))  // 按天窗口
                .process(new Top10ProcessWindowFunction());

        return top10Keywords;
    }

    // 自定义ProcessWindowFunction处理TOP10逻辑
    private static class Top10ProcessWindowFunction
            extends ProcessWindowFunction<Tuple3<String, String, Long>, List<Tuple2<String, Long>>, Tuple, TimeWindow> {

        @Override
        public void process(Tuple key,
                            Context context,
                            Iterable<Tuple3<String, String, Long>> elements,
                            Collector<List<Tuple2<String, Long>>> out) {

            String date = key.getField(0);  // 从Tuple中获取日期

            // 收集该日期下所有关键词的计数
            List<Tuple2<String, Long>> keywordCounts = new ArrayList<>();

            for (Tuple3<String, String, Long> element : elements) {
                keywordCounts.add(Tuple2.of(element.f1, element.f2));
            }

            // 按搜索次数降序排序，取前10
            List<Tuple2<String, Long>> top10 = keywordCounts.stream()
                    .sorted(Comparator.comparingLong((Tuple2<String, Long> tuple) -> tuple.f1).reversed())
                    .limit(10)
                    .collect(Collectors.toList());

            System.out.println("日期 " + date + " 的TOP10搜索词: " + top10);
            out.collect(top10);
        }
    }

    // 从时间戳获取日期字符串 - 支持秒和毫秒时间戳
    private static String getDateFromTimestamp(long timestamp) {
        // 判断时间戳精度
        if (timestamp < 10_000_000_000L) {
            // 秒级时间戳
            return DATE_FORMATTER.format(Instant.ofEpochSecond(timestamp));
        } else {
            // 毫秒级时间戳
            return DATE_FORMATTER.format(Instant.ofEpochMilli(timestamp));
        }
    }

    /**
     * 从JsonObject中提取log_type
     */
    private static String getLogType(JsonObject value) {
        if (value.has("log_type") && !value.get("log_type").isJsonNull()) {
            return value.get("log_type").getAsString();
        }
        return "unknown";
    }
}