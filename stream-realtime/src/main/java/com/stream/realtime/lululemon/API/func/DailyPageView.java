// DailyPageView.java
package com.stream.realtime.lululemon.API.func;

import com.google.gson.JsonObject;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

public class DailyPageView {

    private static final DateTimeFormatter DATE_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneId.of("Asia/Shanghai"));

    /**
     * 获取每日页面访问量统计
     */
    public static DataStream<Tuple3<String, String, Long>> getDailyPageViews(DataStream<JsonObject> withTimestamps, List<String> validPageTypes) {

        // 统计每个页面类型每天的访问次数
        DataStream<Tuple3<String, String, Long>> dailyPageCounts = withTimestamps
                .filter(value -> {
                    String logType = getLogType(value);
                    return isValidPageType(logType, validPageTypes);
                })
                .flatMap((FlatMapFunction<JsonObject, Tuple3<String, String, Long>>) (value, out) -> {
                    String logType = getLogType(value);
                    long timestamp = value.get("ts").getAsLong();
                    String date = getDateFromTimestamp(timestamp);

                    if (logType != null && !logType.equals("unknown")) {
                        out.collect(Tuple3.of(date, logType, 1L));
                    }
                })
                .returns(Types.TUPLE(Types.STRING, Types.STRING, Types.LONG))
                .keyBy(0, 1)  // 按日期和页面类型分组
                .window(WindowConfig.dailyWindow())  // 使用统一的每日窗口
                .sum(2);  // 统计每天每个页面类型的访问次数

        // 格式化输出页面访问量统计
        DataStream<Tuple3<String, String, Long>> formattedPageViews = dailyPageCounts
                .keyBy(0)  // 按日期分组
                .window(WindowConfig.dailyWindow())  // 使用统一的每日窗口
                .process(new PageViewProcessWindowFunction());

        return formattedPageViews;
    }

    /**
     * 页面访问量处理窗口函数
     */
    private static class PageViewProcessWindowFunction
            extends ProcessWindowFunction<Tuple3<String, String, Long>, Tuple3<String, String, Long>, org.apache.flink.api.java.tuple.Tuple, TimeWindow> {

        @Override
        public void process(org.apache.flink.api.java.tuple.Tuple key,
                            Context context,
                            Iterable<Tuple3<String, String, Long>> elements,
                            Collector<Tuple3<String, String, Long>> out) {

            String date = key.getField(0);  // 从Tuple中获取日期

            // 收集该日期下所有页面类型的计数
            List<Tuple3<String, String, Long>> pageCounts = new ArrayList<>();

            for (Tuple3<String, String, Long> element : elements) {
                pageCounts.add(element);
            }

            // 按访问次数降序排序
            List<Tuple3<String, String, Long>> sortedPages = pageCounts.stream()
                    .sorted(Comparator.comparingLong((Tuple3<String, String, Long> tuple) -> tuple.f2).reversed())
                    .collect(Collectors.toList());

            // 输出统计结果
            System.out.println("📊 " + date + " 页面访问量统计:");
            long totalVisits = 0;
            for (Tuple3<String, String, Long> page : sortedPages) {
                String pageName = getPageDisplayName(page.f1);
                long visits = page.f2;
                totalVisits += visits;
                System.out.println("   " + pageName + ": " + String.format("%,d", visits) + " 次访问");
            }
            System.out.println("   总计: " + String.format("%,d", totalVisits) + " 次访问");

            // 输出所有数据
            for (Tuple3<String, String, Long> page : sortedPages) {
                out.collect(page);
            }
            System.out.println("----------------------------------------");

        }

        /**
         * 获取页面显示名称
         */
        private String getPageDisplayName(String pageType) {
            switch (pageType) {
                case "login":
                    return "登录页面";
                case "home":
                    return "首页";
                case "product_list":
                    return "商品列表";
                case "product_detail":
                    return "商品详情";
                case "search":
                    return "搜索页面";
                case "payment":
                    return "支付页面";
                default:
                    return pageType;
            }
        }
    }

    /**
     * 检查是否为有效的页面类型
     */
    private static boolean isValidPageType(String logType, List<String> validPageTypes) {
        return validPageTypes.contains(logType);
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

    /**
     * 从时间戳获取日期字符串 - 支持秒和毫秒时间戳
     */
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
}