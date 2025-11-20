// ProvinceCityHeatMap.java
package com.stream.realtime.lululemon.API.func;

import com.google.gson.JsonObject;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;

public class ProvinceCityHeatMap {

    private static final DateTimeFormatter DATE_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneId.of("Asia/Shanghai"));

    /**
     * 获取省份城市热力统计
     */
    public static DataStream<String> getProvinceCityHeatMap(DataStream<JsonObject> withTimestamps) {

        // 1. 首先进行IP位置解析
        DataStream<JsonObject> withLocation = withTimestamps
                .map(new IpLocationEnrichment())
                .name("ip-location-enrichment");

        // 2. 按省份和城市统计访问量，同时收集IP地址
        DataStream<Tuple4<String, String, Long, String>> provinceCityStats = withLocation
                .filter(json -> {
                    // 过滤有效的位置数据
                    if (!json.has("ip_location") || json.get("ip_location").isJsonNull()) {
                        return false;
                    }
                    String location = json.get("ip_location").getAsString();
                    return !location.equals("内网IP") &&
                            !location.equals("数据库未加载") &&
                            !location.equals("解析失败") &&
                            !location.equals("查询失败") &&
                            !location.equals("未知") &&
                            !location.equals("海外") &&
                            !location.matches(".*[a-zA-Z].*");
                })
                .map(new LocationParserWithIP())  // 使用新的位置解析器，包含IP
                .returns(org.apache.flink.api.common.typeinfo.Types.TUPLE(
                        org.apache.flink.api.common.typeinfo.Types.STRING,
                        org.apache.flink.api.common.typeinfo.Types.STRING,
                        org.apache.flink.api.common.typeinfo.Types.LONG,
                        org.apache.flink.api.common.typeinfo.Types.STRING))
                .keyBy(0, 1)  // 按省份和城市分组
                .window(WindowConfig.dailyWindow())
                .process(new ProvinceCityWithIPProcessor());  // 使用新的处理器

        // 3. 格式化输出为热力图表格
        DataStream<String> heatMapOutput = provinceCityStats
                .keyBy(value -> "all")  // 将所有数据分到同一个key
                .window(WindowConfig.dailyWindow())
                .process(new HeatMapProcessor());

        return heatMapOutput;
    }

    /**
     * 位置解析器 - 包含IP地址
     */
    public static class LocationParserWithIP implements MapFunction<JsonObject, Tuple4<String, String, Long, String>> {

        @Override
        public Tuple4<String, String, Long, String> map(JsonObject json) throws Exception {
            String location = json.get("ip_location").getAsString();
            String ip = extractIP(json);

            // 解析位置信息
            Tuple3<String, String, Long> locationInfo = parseLocation(location);

            return Tuple4.of(locationInfo.f0, locationInfo.f1, locationInfo.f2, ip);
        }

        private String extractIP(JsonObject json) {
            if (json.has("gis") && json.get("gis").isJsonObject()) {
                JsonObject gis = json.getAsJsonObject("gis");
                if (gis.has("ip") && !gis.get("ip").isJsonNull()) {
                    return gis.get("ip").getAsString();
                }
            }
            return "未知IP";
        }

        private Tuple3<String, String, Long> parseLocation(String location) {
            String province = "未知";
            String city = "未知";

            if (location != null && !location.isEmpty()) {
                // 处理包含ISP信息的位置格式：省份-城市(运营商)
                if (location.contains("(")) {
                    location = location.substring(0, location.indexOf("(")).trim();
                }

                // 解析省份和城市
                if (location.contains("-")) {
                    String[] parts = location.split("-");
                    if (parts.length >= 1) {
                        province = cleanLocationName(parts[0]);
                        if (parts.length >= 2) {
                            city = cleanLocationName(parts[1]);
                        } else {
                            city = province;
                        }
                    }
                } else {
                    province = cleanLocationName(location);
                    city = province;
                }
            }

            return Tuple3.of(province, city, 1L);
        }

        private String cleanLocationName(String name) {
            if (name == null) return "未知";
            if (name.contains("省") || name.contains("市") || name.contains("自治区") || name.contains("特别行政区")) {
                return name;
            }
            return name.replace("省", "")
                    .replace("市", "")
                    .replace("自治区", "")
                    .replace("特别行政区", "")
                    .trim();
        }
    }

    /**
     * 省份城市IP处理器 - 聚合相同位置的数据
     */
    public static class ProvinceCityWithIPProcessor extends ProcessWindowFunction<
            Tuple4<String, String, Long, String>,
            Tuple4<String, String, Long, String>,
            org.apache.flink.api.java.tuple.Tuple,
            TimeWindow> {

        @Override
        public void process(org.apache.flink.api.java.tuple.Tuple key,
                            Context context,
                            Iterable<Tuple4<String, String, Long, String>> elements,
                            Collector<Tuple4<String, String, Long, String>> out) {

            // 聚合相同省份城市的数据
            Map<String, Tuple4<String, String, Long, String>> aggregated = new HashMap<>();

            for (Tuple4<String, String, Long, String> element : elements) {
                String locationKey = element.f0 + "-" + element.f1;

                if (aggregated.containsKey(locationKey)) {
                    Tuple4<String, String, Long, String> existing = aggregated.get(locationKey);
                    // 累加访问量，IP地址保持不变（显示第一个IP作为示例）
                    aggregated.put(locationKey, Tuple4.of(
                            element.f0, element.f1, existing.f2 + element.f2, element.f3
                    ));
                } else {
                    aggregated.put(locationKey, element);
                }
            }

            // 输出聚合后的数据
            for (Tuple4<String, String, Long, String> item : aggregated.values()) {
                out.collect(item);
            }
        }
    }

    /**
     * 热力图处理器 - 显示具体IP地址
     */
    public static class HeatMapProcessor extends ProcessWindowFunction<Tuple4<String, String, Long, String>, String, String, TimeWindow> {

        @Override
        public void process(String key, Context context, Iterable<Tuple4<String, String, Long, String>> elements,
                            Collector<String> out) throws Exception {

            // 收集所有数据
            List<Tuple4<String, String, Long, String>> allData = new ArrayList<>();
            for (Tuple4<String, String, Long, String> element : elements) {
                allData.add(element);
            }

            // 按访问量降序排序
            allData.sort((a, b) -> Long.compare(b.f2, a.f2));

            // 计算统计信息
            long totalVisits = allData.stream().mapToLong(item -> item.f2).sum();
            int uniqueProvinces = (int) allData.stream().map(item -> item.f0).distinct().count();
            int uniqueCities = (int) allData.stream().map(item -> item.f1).distinct().count();

        // 获取当前日期
        String currentDate = getDateFromTimestamp(System.currentTimeMillis());

        // 构建热力图输出（省份TOP10已移除，保留详细城市明细）
        StringBuilder output = new StringBuilder();
        output.append("\n").append(currentDate).append(" 全国访问热力图")
            .append("\n")
            .append("=================================================\n")
            .append(String.format("总访问量: %,d | 覆盖省份: %d | 覆盖城市: %d\n",
                totalVisits, uniqueProvinces, uniqueCities))
            .append("=================================================\n")
            .append(String.format("%-12s %-12s %-10s %-15s\n", "省份", "城市", "访问量", "IP地址"))
            .append("-------------------------------------------------\n");

            // 输出详细数据（限制前50条避免输出过长）
            int count = 0;
            for (Tuple4<String, String, Long, String> item : allData) {
                if (count++ >= 50) break;

                String province = truncateString(item.f0, 10);
                String city = truncateString(item.f1, 10);
                long visits = item.f2;
                String ip = item.f3;

//                String heatIndicator = getHeatIndicator(visits, totalVisits);

                output.append(String.format("%-12s %-12s %-10s %-15s\n",
                        province,
                        city,
                        String.format("%,d", visits),
                        ip));
            }

        // 省份TOP10 区块已移除，输出仅包含城市明细和总览
        output.append("=================================================\n");

            out.collect(output.toString());
        }

        private String truncateString(String str, int maxLength) {
            if (str == null) return "未知";
            return str.length() > maxLength ? str.substring(0, maxLength) : str;
        }

//        private String getHeatIndicator(long visits, long totalVisits) {
//            double percentage = totalVisits > 0 ? (double) visits / totalVisits * 100 : 0;
//            if (percentage >= 10) return " 🔥";
//            if (percentage >= 5) return " ⚡";
//            if (percentage >= 2) return " 🔶";
//            if (percentage >= 1) return " 🔸";
//            return "";
//        }
    }

    // 从时间戳获取日期字符串
    private static String getDateFromTimestamp(long timestamp) {
        if (timestamp < 10_000_000_000L) {
            return DATE_FORMATTER.format(Instant.ofEpochSecond(timestamp));
        } else {
            return DATE_FORMATTER.format(Instant.ofEpochMilli(timestamp));
        }
    }

    // 在 ProvinceCityHeatMap.java 中添加以下方法

    /**
     * 获取省份城市热力统计 - 返回Tuple格式用于Doris写入
     */
    public static DataStream<Tuple5<String, String, String, Long, String>> getProvinceCityHeatMapForDoris(DataStream<JsonObject> withTimestamps) {

        // 1. 首先进行IP位置解析
        DataStream<JsonObject> withLocation = withTimestamps
                .map(new IpLocationEnrichment())
                .name("ip-location-enrichment");

        // 2. 按省份和城市统计访问量，同时收集IP地址
        DataStream<Tuple4<String, String, Long, String>> provinceCityStats = withLocation
                .filter(json -> {
                    // 过滤有效的位置数据
                    if (!json.has("ip_location") || json.get("ip_location").isJsonNull()) {
                        return false;
                    }
                    String location = json.get("ip_location").getAsString();
                    return !location.equals("内网IP") &&
                            !location.equals("数据库未加载") &&
                            !location.equals("解析失败") &&
                            !location.equals("查询失败") &&
                            !location.equals("未知") &&
                            !location.equals("海外") &&
                            !location.matches(".*[a-zA-Z].*");
                })
                .map(new LocationParserWithIP())
                .returns(org.apache.flink.api.common.typeinfo.Types.TUPLE(
                        org.apache.flink.api.common.typeinfo.Types.STRING,
                        org.apache.flink.api.common.typeinfo.Types.STRING,
                        org.apache.flink.api.common.typeinfo.Types.LONG,
                        org.apache.flink.api.common.typeinfo.Types.STRING))
                .keyBy(0, 1)  // 按省份和城市分组
                .window(WindowConfig.dailyWindow())
                .process(new ProvinceCityWithIPProcessor());

        // 3. 转换为 Tuple5 格式，添加日期字段
        DataStream<Tuple5<String, String, String, Long, String>> dorisFormat = provinceCityStats
                .map(new MapFunction<Tuple4<String, String, Long, String>, Tuple5<String, String, String, Long, String>>() {
                    @Override
                    public Tuple5<String, String, String, Long, String> map(Tuple4<String, String, Long, String> value) throws Exception {
                        String currentDate = getDateFromTimestamp(System.currentTimeMillis());
                        return Tuple5.of(currentDate, value.f0, value.f1, value.f2, value.f3);
                    }
                })
                .returns(org.apache.flink.api.common.typeinfo.Types.TUPLE(
                        org.apache.flink.api.common.typeinfo.Types.STRING,
                        org.apache.flink.api.common.typeinfo.Types.STRING,
                        org.apache.flink.api.common.typeinfo.Types.STRING,
                        org.apache.flink.api.common.typeinfo.Types.LONG,
                        org.apache.flink.api.common.typeinfo.Types.STRING));

        return dorisFormat;
    }
}