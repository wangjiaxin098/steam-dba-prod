// UserDeviceStats.java
package com.stream.realtime.lululemon.API.func;

import com.google.gson.JsonObject;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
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
import org.apache.flink.api.java.tuple.Tuple4;

public class UserDeviceStats {

    private static final DateTimeFormatter DATE_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneId.of("Asia/Shanghai"));

    /**
     * 获取每日设备品牌统计
     */
    public static DataStream<List<Tuple2<String, Long>>> getDailyDeviceBrandStats(DataStream<JsonObject> withTimestamps) {

        // 统计每个设备品牌每天的访问次数
        DataStream<Tuple3<String, String, Long>> dailyDeviceBrandCounts = withTimestamps
                .flatMap((FlatMapFunction<JsonObject, Tuple3<String, String, Long>>) (value, out) -> {
                    if (value.has("device") && value.get("device").isJsonObject()) {
                        JsonObject device = value.getAsJsonObject("device");
                        if (device.has("brand") && !device.get("brand").isJsonNull()) {
                            String date = getDateFromTimestamp(value.get("ts").getAsLong());
                            String brand = device.get("brand").getAsString();
                            if (brand != null && !brand.trim().isEmpty()) {
                                out.collect(Tuple3.of(date, brand.trim().toLowerCase(), 1L));
                            }
                        }
                    }
                })
                .returns(Types.TUPLE(Types.STRING, Types.STRING, Types.LONG))
                .keyBy(0, 1)  // 按日期和设备品牌分组
                .window(WindowConfig.dailyWindow())  // 使用统一的每日窗口
                .sum(2);  // 统计每天每个设备品牌的访问次数

        // 获取每天设备品牌统计（按访问量排序）
        DataStream<List<Tuple2<String, Long>>> deviceBrandStats = dailyDeviceBrandCounts
                .keyBy(0)  // 按日期分组
                .window(WindowConfig.dailyWindow())  // 使用统一的每日窗口
                .process(new DeviceBrandProcessWindowFunction());

        return deviceBrandStats;
    }


    // 自定义ProcessWindowFunction处理设备品牌统计逻辑
    private static class DeviceBrandProcessWindowFunction
            extends ProcessWindowFunction<Tuple3<String, String, Long>, List<Tuple2<String, Long>>, org.apache.flink.api.java.tuple.Tuple, TimeWindow> {

        @Override
        public void process(org.apache.flink.api.java.tuple.Tuple key,
                            Context context,
                            Iterable<Tuple3<String, String, Long>> elements,
                            Collector<List<Tuple2<String, Long>>> out) {

            String date = key.getField(0);  // 从Tuple中获取日期

            // 收集该日期下所有设备品牌的计数
            List<Tuple2<String, Long>> brandCounts = new ArrayList<>();

            for (Tuple3<String, String, Long> element : elements) {
                brandCounts.add(Tuple2.of(element.f1, element.f2));
            }

            // 按访问次数降序排序
            List<Tuple2<String, Long>> sortedBrands = brandCounts.stream()
                    .sorted(Comparator.comparingLong((Tuple2<String, Long> tuple) -> tuple.f1).reversed())
                    .collect(Collectors.toList());

            System.out.println("日期 " + date + " 的设备品牌统计: " + sortedBrands);
            out.collect(sortedBrands);
        }
    }

    // 自定义ProcessWindowFunction处理平台统计逻辑
    private static class PlatformProcessWindowFunction
            extends ProcessWindowFunction<Tuple3<String, String, Long>, List<Tuple2<String, Long>>, org.apache.flink.api.java.tuple.Tuple, TimeWindow> {

        @Override
        public void process(org.apache.flink.api.java.tuple.Tuple key,
                            Context context,
                            Iterable<Tuple3<String, String, Long>> elements,
                            Collector<List<Tuple2<String, Long>>> out) {

            String date = key.getField(0);  // 从Tuple中获取日期

            // 收集该日期下所有平台的计数
            List<Tuple2<String, Long>> platformCounts = new ArrayList<>();

            for (Tuple3<String, String, Long> element : elements) {
                platformCounts.add(Tuple2.of(element.f1, element.f2));
            }

            // 按访问次数降序排序
            List<Tuple2<String, Long>> sortedPlatforms = platformCounts.stream()
                    .sorted(Comparator.comparingLong((Tuple2<String, Long> tuple) -> tuple.f1).reversed())
                    .collect(Collectors.toList());

            System.out.println("日期 " + date + " 的平台统计: " + sortedPlatforms);
            out.collect(sortedPlatforms);
        }
    }

    // 自定义ProcessWindowFunction处理网络类型统计逻辑
    private static class NetworkProcessWindowFunction
            extends ProcessWindowFunction<Tuple3<String, String, Long>, List<Tuple2<String, Long>>, org.apache.flink.api.java.tuple.Tuple, TimeWindow> {

        @Override
        public void process(org.apache.flink.api.java.tuple.Tuple key,
                            Context context,
                            Iterable<Tuple3<String, String, Long>> elements,
                            Collector<List<Tuple2<String, Long>>> out) {

            String date = key.getField(0);  // 从Tuple中获取日期

            // 收集该日期下所有网络类型的计数
            List<Tuple2<String, Long>> networkCounts = new ArrayList<>();

            for (Tuple3<String, String, Long> element : elements) {
                networkCounts.add(Tuple2.of(element.f1, element.f2));
            }

            // 按访问次数降序排序
            List<Tuple2<String, Long>> sortedNetworks = networkCounts.stream()
                    .sorted(Comparator.comparingLong((Tuple2<String, Long> tuple) -> tuple.f1).reversed())
                    .collect(Collectors.toList());

            System.out.println("日期 " + date + " 的网络类型统计: " + sortedNetworks);
            out.collect(sortedNetworks);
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

    public static DataStream<List<Tuple4<String, String, String, Long>>> getDailyDeviceBrandStatsWithPlatform(DataStream<JsonObject> withTimestamps) {

        // 统计每个设备品牌每天的访问次数（带平台信息）
        DataStream<Tuple4<String, String, String, Long>> dailyDeviceBrandCounts = withTimestamps
                .flatMap((FlatMapFunction<JsonObject, Tuple4<String, String, String, Long>>) (value, out) -> {
                    if (value.has("device") && value.get("device").isJsonObject()) {
                        JsonObject device = value.getAsJsonObject("device");
                        if (device.has("brand") && !device.get("brand").isJsonNull()) {
                            String date = getDateFromTimestamp(value.get("ts").getAsLong());
                            String brand = device.get("brand").getAsString();
                            if (brand != null && !brand.trim().isEmpty()) {
                                String platform = getDevicePlatform(brand);
                                String deviceModel = getDeviceModel(brand, device);
                                out.collect(Tuple4.of(date, platform, brand.trim().toLowerCase(), 1L));
                            }
                        }
                    }
                })
                .returns(Types.TUPLE(Types.STRING, Types.STRING, Types.STRING, Types.LONG))
                .keyBy(0, 1, 2)  // 按日期、平台和设备品牌分组
                .window(WindowConfig.dailyWindow())  // 使用统一的每日窗口
                .sum(3);  // 统计每天每个平台+设备品牌的访问次数

        // 获取每天设备品牌统计（按访问量排序）
        DataStream<List<Tuple4<String, String, String, Long>>> deviceBrandStats = dailyDeviceBrandCounts
                .keyBy(0)  // 按日期分组
                .window(WindowConfig.dailyWindow())  // 使用统一的每日窗口
                .process(new DeviceBrandWithPlatformProcessWindowFunction());

        return deviceBrandStats;
    }

    /**
     * 判断设备平台的工具方法
     */
    private static String getDevicePlatform(String deviceBrand) {
        if (deviceBrand == null) return "unknown";

        String brandLower = deviceBrand.toLowerCase();
        if (brandLower.contains("iphone") || brandLower.contains("ipad") ||
                brandLower.equals("iphone") || brandLower.equals("apple")) {
            return "ios";
        } else {
            return "android";
        }
    }

    /**
     * 获取设备型号（简化版）
     */
    private static String getDeviceModel(String deviceBrand, JsonObject device) {
        // 优先从设备信息中获取型号
        if (device.has("model") && !device.get("model").isJsonNull()) {
            return device.get("model").getAsString();
        }

        // 如果没有型号信息，根据品牌返回默认型号
        String brandLower = deviceBrand.toLowerCase();
        switch (brandLower) {
            case "iphone":
                return "iPhone_Default";
            case "huawei":
                return "Huawei_Default";
            case "xiaomi":
                return "Xiaomi_Default";
            case "oppo":
                return "Oppo_Default";
            case "vivo":
                return "Vivo_Default";
            case "samsung":
                return "Samsung_Default";
            case "honor":
                return "Honor_Default";
            case "redmi":
                return "Redmi_Default";
            case "oneplus":
                return "OnePlus_Default";
            case "meizu":
                return "Meizu_Default";
            case "realme":
                return "Realme_Default";
            case "hinova":
                return "HiNova_Default";
            case "ptac":
                return "PTAC_Default";
            default:
                return deviceBrand + "_Default";
        }
    }

    // 自定义ProcessWindowFunction处理带平台信息的设备品牌统计逻辑
    private static class DeviceBrandWithPlatformProcessWindowFunction
            extends ProcessWindowFunction<Tuple4<String, String, String, Long>, List<Tuple4<String, String, String, Long>>, org.apache.flink.api.java.tuple.Tuple, TimeWindow> {

        @Override
        public void process(org.apache.flink.api.java.tuple.Tuple key,
                            Context context,
                            Iterable<Tuple4<String, String, String, Long>> elements,
                            Collector<List<Tuple4<String, String, String, Long>>> out) {

            String date = key.getField(0);  // 从Tuple中获取日期

            // 收集该日期下所有设备品牌的计数
            List<Tuple4<String, String, String, Long>> brandCounts = new ArrayList<>();

            for (Tuple4<String, String, String, Long> element : elements) {
                brandCounts.add(Tuple4.of(element.f0, element.f1, element.f2, element.f3));
            }

            // 按访问次数降序排序
            List<Tuple4<String, String, String, Long>> sortedBrands = brandCounts.stream()
                    .sorted(Comparator.comparingLong((Tuple4<String, String, String, Long> tuple) -> tuple.f3).reversed())
                    .collect(Collectors.toList());

            // 格式化输出，显示平台信息
            StringBuilder display = new StringBuilder("设备品牌统计(带平台)> ");
            for (Tuple4<String, String, String, Long> stat : sortedBrands) {
                String platformDisplay = "ios".equals(stat.f1) ? "iPhone" : "Android";
                display.append(String.format("(%s,%d,%s) ", stat.f2, stat.f3, platformDisplay));
            }
            System.out.println("日期 " + date + " 的设备品牌统计: " + display.toString());

            out.collect(sortedBrands);
        }
    }
}