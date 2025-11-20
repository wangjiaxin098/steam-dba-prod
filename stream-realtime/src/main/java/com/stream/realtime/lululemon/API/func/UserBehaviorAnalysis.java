// UserBehaviorAnalysis.java
package com.stream.realtime.lululemon.API.func;

import com.google.gson.JsonObject;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;

// 添加导入
import com.stream.realtime.lululemon.API.func.WindowConfig;

public class UserBehaviorAnalysis {

    private static final DateTimeFormatter DATE_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneId.of("Asia/Shanghai"));

    private static final DateTimeFormatter HOUR_FORMATTER =
            DateTimeFormatter.ofPattern("HH").withZone(ZoneId.of("Asia/Shanghai"));

    /**
     * 获取用户行为分析统计
     */
    public static DataStream<String> getUserBehaviorAnalysis(DataStream<JsonObject> withTimestamps) {

        // 直接使用process方法，这是最直接的方式
        DataStream<String> userBehaviorStats = withTimestamps
                .keyBy(value -> {
                    // 提取用户ID作为key
                    String userId = extractUserId(value);
                    return userId != null ? userId : "unknown";
                })
                .window(WindowConfig.dailyWindow())  // 改为统一的每日窗口，与其他指标对齐
                .process(new UserBehaviorProcessFunction());

        return userBehaviorStats;
    }

    // 其他方法保持不变...
    // 使用ProcessWindowFunction处理用户行为分析
    public static class UserBehaviorProcessFunction
            extends ProcessWindowFunction<JsonObject, String, String, TimeWindow> {

        @Override
        public void process(String userId,
                            Context context,
                            Iterable<JsonObject> elements,
                            Collector<String> out) throws Exception {

            // 使用数据结构来组织用户行为数据
            Set<String> loginDates = new HashSet<>();  // 登录日期集合
            Set<String> loginHours = new HashSet<>();  // 登录时间段集合
            boolean hasPurchase = false;
            boolean hasSearch = false;
            boolean hasBrowse = false;

            // 处理每个行为事件
            for (JsonObject value : elements) {
                if (value == null) continue;

                // 提取时间信息
                long timestamp = value.get("ts").getAsLong();
                String date = getDateFromTimestamp(timestamp);
                String hour = getHourFromTimestamp(timestamp);

                // 提取行为类型
                String logType = getLogType(value);
                String behaviorType = mapToBehaviorType(logType);

                if (behaviorType != null) {
                    // 记录登录日期
                    loginDates.add(date);

                    // 记录登录时间段（如果是登录行为）
                    if ("login".equals(behaviorType)) {
                        loginHours.add(hour);
                    }

                    // 标记行为类型
                    switch (behaviorType) {
                        case "purchase":
                            hasPurchase = true;
                            break;
                        case "search":
                            hasSearch = true;
                            break;
                        case "browse":
                            hasBrowse = true;
                            break;
                    }
                }
            }

            // 分析登录时间段
            String loginTimeRange = analyzeLoginTimeRange(loginHours);

            // 构建输出字符串
            String result = String.format(
                    "用户行为分析 - 用户ID: %s, 登录天数: %d, 登录日期: %s, 购买: %s, 搜索: %s, 浏览: %s, 登录时段: %s, 登录小时: %s",
                    userId,
                    loginDates.size(),
                    String.join(",", new ArrayList<>(loginDates)),
                    hasPurchase ? "是" : "否",
                    hasSearch ? "是" : "否",
                    hasBrowse ? "是" : "否",
                    loginTimeRange,
                    String.join(",", new ArrayList<>(loginHours))
            );

            out.collect(result);
        }
    }

    // 其他辅助方法保持不变...
    // 分析登录时间段
    private static String analyzeLoginTimeRange(Set<String> loginHours) {
        if (loginHours.isEmpty()) {
            return "无登录记录";
        }

        // 将小时转换为整数并排序
        List<Integer> hours = new ArrayList<>();
        for (String hour : loginHours) {
            try {
                hours.add(Integer.parseInt(hour));
            } catch (NumberFormatException e) {
                // 忽略格式错误的数据
            }
        }

        if (hours.isEmpty()) {
            return "无有效登录时间";
        }

        Collections.sort(hours);

        // 分析时间段
        int minHour = hours.get(0);
        int maxHour = hours.get(hours.size() - 1);

        // 判断主要活跃时段
        Map<String, Integer> timeSlotCount = new HashMap<>();
        for (int hour : hours) {
            String timeSlot = getTimeSlot(hour);
            timeSlotCount.put(timeSlot, timeSlotCount.getOrDefault(timeSlot, 0) + 1);
        }

        // 找到最活跃的时段
        String mainTimeSlot = timeSlotCount.entrySet().stream()
                .max(Map.Entry.comparingByValue())
                .map(Map.Entry::getKey)
                .orElse("未知");

        return String.format("%02d-%02d时,主要:%s", minHour, maxHour, mainTimeSlot);
    }

    // 根据小时获取时间段
    private static String getTimeSlot(int hour) {
        if (hour >= 6 && hour < 12) {
            return "6:00-12:00";
        } else if (hour >= 12 && hour < 14) {
            return "12:00-14:00";
        } else if (hour >= 14 && hour < 18) {
            return "14:02-18:00";
        } else if (hour >= 18 && hour < 22) {
            return "18:00-22:00";
        } else {
            return "23:00-6:00";
        }
    }

    // 从JsonObject中提取用户ID
    private static String extractUserId(JsonObject value) {
        // 优先从user_id字段提取
        if (value.has("user_id") && !value.get("user_id").isJsonNull()) {
            return value.get("user_id").getAsString();
        }
        // 其次从device中的userkey提取
        if (value.has("device") && value.get("device").isJsonObject()) {
            JsonObject device = value.getAsJsonObject("device");
            if (device.has("userkey") && !device.get("userkey").isJsonNull()) {
                return device.get("userkey").getAsString();
            }
        }
        return null;
    }

    // 从JsonObject中提取log_type并映射到行为类型
    private static String getLogType(JsonObject value) {
        if (value.has("log_type") && !value.get("log_type").isJsonNull()) {
            return value.get("log_type").getAsString();
        }
        return "unknown";
    }

    // 将log_type映射到行为类型
    private static String mapToBehaviorType(String logType) {
        switch (logType) {
            case "login":
                return "login";
            case "payment":
                return "purchase";
            case "search":
                return "search";
            case "home":
            case "product_list":
            case "product_detail":
                return "browse";
            default:
                return null;  // 忽略其他类型
        }
    }

    // 从时间戳获取日期字符串
    private static String getDateFromTimestamp(long timestamp) {
        if (timestamp < 10_000_000_000L) {
            return DATE_FORMATTER.format(Instant.ofEpochSecond(timestamp));
        } else {
            return DATE_FORMATTER.format(Instant.ofEpochMilli(timestamp));
        }
    }

    // 从时间戳获取小时字符串
    private static String getHourFromTimestamp(long timestamp) {
        LocalDateTime dateTime;
        if (timestamp < 10_000_000_000L) {
            dateTime = LocalDateTime.ofInstant(Instant.ofEpochSecond(timestamp), ZoneId.of("Asia/Shanghai"));
        } else {
            dateTime = LocalDateTime.ofInstant(Instant.ofEpochMilli(timestamp), ZoneId.of("Asia/Shanghai"));
        }
        return HOUR_FORMATTER.format(dateTime);
    }

    /**
     * 生成ES格式的用户画像数据
     */
    public static DataStream<String> generateUserProfileForES(DataStream<JsonObject> withTimestamps) {

        return withTimestamps
                .keyBy(value -> {
                    String userId = extractUserId(value);
                    return userId != null ? userId : "unknown_" + UUID.randomUUID();
                })
                .window(WindowConfig.dailyWindow())
                .process(new UserProfileESGenerator());
    }

    /**
     * ES格式用户画像生成器
     */
    /**
     * ES格式用户画像生成器
     */
    public static class UserProfileESGenerator
            extends ProcessWindowFunction<JsonObject, String, String, TimeWindow> {

        private static final DateTimeFormatter DATE_TIME_FORMATTER =
                DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss").withZone(ZoneId.of("Asia/Shanghai"));

        @Override
        public void process(String userId, Context context, Iterable<JsonObject> elements,
                            Collector<String> out) throws Exception {

            // 统计用户行为 - 添加更多维度
            Set<String> loginDates = new TreeSet<>();  // 使用TreeSet自动排序
            Set<String> loginHours = new HashSet<>();
            boolean hasPurchase = false;
            boolean hasSearch = false;
            boolean hasBrowse = false;
            int purchaseCount = 0;
            int searchCount = 0;
            int browseCount = 0;
            String lastLoginTime = "";
            String firstLoginDate = "";
            Set<String> accessedPages = new HashSet<>(); // 访问的页面类型

            // 按时间排序处理事件
            List<JsonObject> sortedEvents = new ArrayList<>();
            for (JsonObject value : elements) {
                if (value != null) sortedEvents.add(value);
            }

            // 按时间戳排序
            sortedEvents.sort((a, b) -> Long.compare(
                    a.get("ts").getAsLong(),
                    b.get("ts").getAsLong()
            ));

            for (JsonObject value : sortedEvents) {
                // 提取时间信息
                long timestamp = value.get("ts").getAsLong();
                String date = getDateFromTimestamp(timestamp);
                String hour = getHourFromTimestamp(timestamp);
                String dateTime = getDateTimeFromTimestamp(timestamp);

                // 记录登录信息
                if (loginDates.isEmpty()) {
                    firstLoginDate = date;
                }
                loginDates.add(date);
                loginHours.add(hour);
                lastLoginTime = dateTime;

                // 记录访问的页面类型
                String logType = getLogType(value);
                accessedPages.add(logType);

                // 分析行为类型
                switch (logType) {
                    case "payment":
                        hasPurchase = true;
                        purchaseCount++;
                        break;
                    case "search":
                        hasSearch = true;
                        searchCount++;
                        break;
                    case "home":
                    case "product_list":
                    case "product_detail":
                        hasBrowse = true;
                        browseCount++;
                        break;
                    case "login":
                        // 登录行为单独记录
                        break;
                }
            }

            // 计算用户活跃度评分
            int activityScore = calculateActivityScore(
                    loginDates.size(), purchaseCount, searchCount, browseCount
            );

            // 构建更丰富的ES文档
            JsonObject esDoc = new JsonObject();

            // 基础信息
            esDoc.addProperty("user_id", userId);
            esDoc.addProperty("first_login_date", firstLoginDate);
            esDoc.addProperty("last_login_time", lastLoginTime);
            esDoc.addProperty("login_dates", String.join(",", loginDates));
            esDoc.addProperty("total_login_days", loginDates.size());

            // 行为统计
            esDoc.addProperty("has_purchase", hasPurchase);
            esDoc.addProperty("has_search", hasSearch);
            esDoc.addProperty("has_browse", hasBrowse);
            esDoc.addProperty("purchase_count", purchaseCount);
            esDoc.addProperty("search_count", searchCount);
            esDoc.addProperty("browse_count", browseCount);
            esDoc.addProperty("total_actions", purchaseCount + searchCount + browseCount);

            // 时间段分析 - 修复语法错误
            esDoc.addProperty("login_time_period", analyzeLoginTimePeriod(loginHours));
            esDoc.addProperty("preferred_login_hours", String.join(",", loginHours));

            // 用户分层
            esDoc.addProperty("activity_score", activityScore);
            esDoc.addProperty("user_tier", determineUserTier(activityScore));
            esDoc.addProperty("accessed_pages", String.join(",", accessedPages));

            // 行为标签 - 修复语法错误
            List<String> behaviorTags = generateBehaviorTags(
                    hasPurchase, hasSearch, hasBrowse, purchaseCount, searchCount, browseCount
            );
            esDoc.addProperty("behavior_tags", String.join(",", behaviorTags));

            esDoc.addProperty("update_time", DATE_TIME_FORMATTER.format(Instant.now()));

            out.collect(esDoc.toString());
        }

        // 新增：计算用户活跃度评分 - 修复方法实现
        private int calculateActivityScore(int loginDays, int purchaseCount, int searchCount, int browseCount) {
            int score = loginDays * 10;                    // 登录天数权重
            score += purchaseCount * 5;                    // 购买行为权重
            score += searchCount * 3;                      // 搜索行为权重
            score += browseCount * 1;                      // 浏览行为权重
            return Math.min(score, 100);                   // 限制最大100分
        }

        // 新增：用户分层
        private String determineUserTier(int activityScore) {
            if (activityScore >= 80) return "高价值用户";
            else if (activityScore >= 50) return "活跃用户";
            else if (activityScore >= 20) return "普通用户";
            else return "沉默用户";
        }

        // 新增：生成行为标签方法
        private List<String> generateBehaviorTags(boolean hasPurchase, boolean hasSearch, boolean hasBrowse,
                                                  int purchaseCount, int searchCount, int browseCount) {
            List<String> tags = new ArrayList<>();

            // 购买行为标签
            if (hasPurchase) {
                if (purchaseCount > 5) {
                    tags.add("frequent_buyer");
                    tags.add("high_value");
                } else if (purchaseCount > 2) {
                    tags.add("regular_buyer");
                } else {
                    tags.add("occasional_buyer");
                }
            }

            // 搜索行为标签
            if (hasSearch) {
                if (searchCount > 10) {
                    tags.add("active_searcher");
                    tags.add("explorer");
                } else if (searchCount > 5) {
                    tags.add("frequent_searcher");
                } else {
                    tags.add("casual_searcher");
                }
            }

            // 浏览行为标签
            if (hasBrowse) {
                if (browseCount > 20) {
                    tags.add("heavy_browser");
                    tags.add("engaged_user");
                } else if (browseCount > 10) {
                    tags.add("regular_browser");
                } else {
                    tags.add("light_browser");
                }
            }

            // 综合行为标签
            if (hasPurchase && hasSearch && hasBrowse) {
                tags.add("multi_behavior_user");
            } else if (hasSearch && hasBrowse) {
                tags.add("research_user");
            }

            // 用户活跃度标签
            int totalActions = purchaseCount + searchCount + browseCount;
            if (totalActions > 30) {
                tags.add("highly_active");
            } else if (totalActions > 15) {
                tags.add("moderately_active");
            } else if (totalActions > 5) {
                tags.add("lightly_active");
            }

            // 如果没有主要行为
            if (!hasPurchase && !hasSearch && !hasBrowse) {
                tags.add("inactive_user");
                tags.add("login_only");
            }

            return tags;
        }

        // 时间段分析
        private String analyzeLoginTimePeriod(Set<String> loginHours) {
            if (loginHours.isEmpty()) return "unknown";

            Map<String, Integer> periodCount = new HashMap<>();
            for (String hour : loginHours) {
                try {
                    int h = Integer.parseInt(hour);
                    if (h >= 6 && h < 12) {
                        periodCount.put("morning", periodCount.getOrDefault("morning 6-12", 0) + 1);
                    } else if (h >= 12 && h < 14) {
                        periodCount.put("noon", periodCount.getOrDefault("noon 12-14", 0) + 1);
                    } else if (h >= 14 && h < 18) {
                        periodCount.put("afternoon", periodCount.getOrDefault("afternoon 14-16", 0) + 1);
                    } else if (h >= 18 && h < 22) {
                        periodCount.put("evening", periodCount.getOrDefault("evening 18-22", 0) + 1);
                    } else {
                        periodCount.put("night", periodCount.getOrDefault("night 22-6", 0) + 1);
                    }
                } catch (NumberFormatException e) {
                    // 忽略格式错误的小时数据
                }
            }

            return periodCount.entrySet().stream()
                    .max(Map.Entry.comparingByValue())
                    .map(Map.Entry::getKey)
                    .orElse("unknown");
        }

        private String getDateTimeFromTimestamp(long timestamp) {
            Instant instant = timestamp < 10_000_000_000L ?
                    Instant.ofEpochSecond(timestamp) : Instant.ofEpochMilli(timestamp);
            return DATE_TIME_FORMATTER.format(instant);
        }
    }


}