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
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.stream.Collectors;

// 添加导入
import com.stream.realtime.lululemon.API.func.WindowConfig;

public class UserPathAnalysis {

    private static final DateTimeFormatter DATE_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneId.of("Asia/Shanghai"));

    /**
     * 获取用户路径分析结果 - 显示所有路径
     */
    public static DataStream<List<Tuple2<String, Long>>> getUserPathAnalysis(DataStream<JsonObject> withTimestamps) {

        // 处理用户路径数据
        DataStream<Tuple3<String, String, String>> userPaths = withTimestamps
                .filter(value -> {
                    String logType = getLogType(value);
                    return isValidPageType(logType);
                })
                .flatMap((FlatMapFunction<JsonObject, Tuple3<String, String, String>>) (value, out) -> {
                    String userId = getUserId(value);
                    String date = getDateFromTimestamp(value.get("ts").getAsLong());
                    String pageType = getLogType(value);

                    if (userId != null && !userId.isEmpty() && pageType != null) {
                        out.collect(Tuple3.of(date, userId, pageType));
                    }
                })
                .returns(Types.TUPLE(Types.STRING, Types.STRING, Types.STRING));

        // 按天窗口聚合所有用户的路径
        DataStream<List<Tuple2<String, Long>>> pathAnalysis = userPaths
                .keyBy(0)  // 按日期分组
                .window(WindowConfig.dailyWindow())  // 使用统一的每日窗口
                .process(new AllPathsProcessWindowFunction());

        return pathAnalysis;
    }

    // 其他方法保持不变...
    // 显示所有路径的ProcessWindowFunction
    private static class AllPathsProcessWindowFunction
            extends ProcessWindowFunction<Tuple3<String, String, String>, List<Tuple2<String, Long>>, Tuple, TimeWindow> {

        @Override
        public void process(Tuple key,
                            Context context,
                            Iterable<Tuple3<String, String, String>> elements,
                            Collector<List<Tuple2<String, Long>>> out) {

            String date = key.getField(0);

            // 按用户分组，收集每个用户的访问序列
            Map<String, List<String>> userSessions = new HashMap<>();

            for (Tuple3<String, String, String> element : elements) {
                String userId = element.f1;
                String pageType = element.f2;
                userSessions.computeIfAbsent(userId, k -> new ArrayList<>()).add(pageType);
            }

            // 分析路径转换
            Map<String, Long> allTransitions = new HashMap<>();

            for (List<String> userPath : userSessions.values()) {
                // 清理路径：去除连续重复页面
                List<String> cleanedPath = cleanPath(userPath);

                // 统计这个用户的路径转换
                for (int i = 0; i < cleanedPath.size() - 1; i++) {
                    String fromPage = cleanedPath.get(i);
                    String toPage = cleanedPath.get(i + 1);
                    String transition = fromPage + "→" + toPage;

                    allTransitions.put(transition, allTransitions.getOrDefault(transition, 0L) + 1);
                }
            }

            // 按频率排序，显示所有路径（不限制数量）
            List<Tuple2<String, Long>> allPaths = allTransitions.entrySet().stream()
                    .sorted(Map.Entry.<String, Long>comparingByValue().reversed())
                    .map(entry -> Tuple2.of(entry.getKey(), entry.getValue()))
                    .collect(Collectors.toList());

            // 简洁输出
            System.out.println("日期 " + date + " 的路径分析: " + allPaths);
            out.collect(allPaths);
        }

        /**
         * 清理路径：去除连续的重复页面
         */
        private List<String> cleanPath(List<String> path) {
            if (path.isEmpty()) {
                return path;
            }

            List<String> cleaned = new ArrayList<>();
            cleaned.add(path.get(0));

            for (int i = 1; i < path.size(); i++) {
                if (!path.get(i).equals(path.get(i - 1))) {
                    cleaned.add(path.get(i));
                }
            }

            return cleaned;
        }
    }

    /**
     * 从JsonObject中提取user_id
     */
    private static String getUserId(JsonObject value) {
        if (value.has("user_id") && !value.get("user_id").isJsonNull()) {
            return value.get("user_id").getAsString();
        }
        // 如果user_id不存在，尝试使用device中的userkey
        if (value.has("device") && value.get("device").isJsonObject()) {
            JsonObject device = value.getAsJsonObject("device");
            if (device.has("userkey") && !device.get("userkey").isJsonNull()) {
                return "device_" + device.get("userkey").getAsString();
            }
        }
        return "unknown_user";
    }

    /**
     * 检查是否为有效的页面类型
     */
    private static boolean isValidPageType(String logType) {
        return Arrays.asList("login", "home", "product_list", "product_detail", "search", "payment")
                .contains(logType);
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
}