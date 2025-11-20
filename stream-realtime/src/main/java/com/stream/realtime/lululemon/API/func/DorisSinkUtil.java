// DorisSinkUtil.java
package com.stream.realtime.lululemon.API.func;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.jdbc.JdbcStatementBuilder;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.api.java.tuple.Tuple4;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.List;

public class DorisSinkUtil {

    private static final String DORIS_URL  = "jdbc:mysql://172.24.56.116:9030/spider_db";
    private static final String USERNAME   = "root";
    private static final String PASSWORD   = "123456";

    /* ===================== 安全日期转换 ===================== */
    private static java.sql.Date safeParseDate(String dateStr) {
        try {
            return java.sql.Date.valueOf(dateStr);
        } catch (IllegalArgumentException e) {
            System.err.println("⚠️ 非法日期格式: " + dateStr + " ，已替换为 1970-01-01");
            return java.sql.Date.valueOf("1970-01-01");
        }
    }
    /* ======================================================= */

    // 页面访问量 Sink
    public static SinkFunction<Tuple3<String, String, Long>> createPageViewStatsSink() {
        String sql = "INSERT INTO page_view_stats (date, page_type, visits, update_time) VALUES (?, ?, ?, ?)";
        return JdbcSink.sink(sql,
                (JdbcStatementBuilder<Tuple3<String, String, Long>>) (ps, t) -> {
                    ps.setDate(1, safeParseDate(t.f0));
                    ps.setString(2, t.f1);
                    ps.setLong(3, t.f2);
                    ps.setTimestamp(4, new Timestamp(System.currentTimeMillis()));
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(1000)
                        .withBatchIntervalMs(5000)
                        .withMaxRetries(3)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl(DORIS_URL)
                        .withDriverName("com.mysql.cj.jdbc.Driver")
                        .withUsername(USERNAME)
                        .withPassword(PASSWORD)
                        .build());
    }

    // 搜索词统计 Sink - 修改为处理 Tuple3<String, String, Long> 格式
    public static SinkFunction<Tuple3<String, String, Long>> createKeywordStatsSink() {
        String sql = "INSERT INTO keyword_stats (date, keyword, search_count, update_time) VALUES (?, ?, ?, ?)";
        return JdbcSink.sink(sql,
                (JdbcStatementBuilder<Tuple3<String, String, Long>>) (ps, t) -> {
                    ps.setDate(1, safeParseDate(t.f0));
                    ps.setString(2, t.f1);
                    ps.setLong(3, t.f2);
                    ps.setTimestamp(4, new Timestamp(System.currentTimeMillis()));
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(1000)
                        .withBatchIntervalMs(5000)
                        .withMaxRetries(3)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl(DORIS_URL)
                        .withDriverName("com.mysql.cj.jdbc.Driver")
                        .withUsername(USERNAME)
                        .withPassword(PASSWORD)
                        .build());
    }

    // 地理位置热力图 Sink - 适配新的数据结构
    public static SinkFunction<Tuple5<String, String, String, Long, String>> createLocationHeatmapSink() {
        String sql = "INSERT INTO location_heatmap (date, province, city, visits, ip_address, update_time) VALUES (?, ?, ?, ?, ?, ?)";
        return JdbcSink.sink(sql,
                (JdbcStatementBuilder<Tuple5<String, String, String, Long, String>>) (ps, t) -> {
                    ps.setDate(1, safeParseDate(t.f0));
                    ps.setString(2, t.f1);
                    ps.setString(3, t.f2);
                    ps.setLong(4, t.f3);
                    ps.setString(5, t.f4);
                    ps.setTimestamp(6, new Timestamp(System.currentTimeMillis()));
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(1000)
                        .withBatchIntervalMs(5000)
                        .withMaxRetries(3)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl(DORIS_URL)
                        .withDriverName("com.mysql.cj.jdbc.Driver")
                        .withUsername(USERNAME)
                        .withPassword(PASSWORD)
                        .build());
    }

    // 设备品牌统计 Sink
    public static SinkFunction<Tuple3<String, String, Long>> createDeviceStatsSink() {
        String sql = "INSERT INTO device_stats (date, device_brand, visits, update_time) VALUES (?, ?, ?, ?)";
        return JdbcSink.sink(sql,
                (JdbcStatementBuilder<Tuple3<String, String, Long>>) (ps, t) -> {
                    ps.setDate(1, safeParseDate(t.f0));
                    ps.setString(2, t.f1);
                    ps.setLong(3, t.f2);
                    ps.setTimestamp(4, new Timestamp(System.currentTimeMillis()));
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(1000)
                        .withBatchIntervalMs(5000)
                        .withMaxRetries(3)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl(DORIS_URL)
                        .withDriverName("com.mysql.cj.jdbc.Driver")
                        .withUsername(USERNAME)
                        .withPassword(PASSWORD)
                        .build());
    }

    // 设备品牌统计 Sink（带平台信息）
    public static SinkFunction<Tuple4<String, String, String, Long>> createDeviceStatsWithPlatformSink() {
        String sql = "INSERT INTO device_stats (dt, platform, device_brand, device_model, visits, update_time) VALUES (?, ?, ?, ?, ?, ?)";
        return JdbcSink.sink(sql,
                (JdbcStatementBuilder<Tuple4<String, String, String, Long>>) (ps, t) -> {
                    try {
                        // 数据验证和清理
                        String date = validateAndCleanDate(t.f0);
                        String platform = validateAndCleanPlatform(t.f1);
                        String deviceBrand = validateAndCleanDeviceBrand(t.f2);
                        String deviceModel = validateAndCleanDeviceModel(deviceBrand);
                        Long visits = t.f3 != null ? t.f3 : 0L;

                        ps.setDate(1, safeParseDate(date));
                        ps.setString(2, platform);
                        ps.setString(3, deviceBrand);
                        ps.setString(4, deviceModel);
                        ps.setLong(5, visits);
                        ps.setTimestamp(6, new Timestamp(System.currentTimeMillis()));
                    } catch (Exception e) {
                        System.err.println("数据验证失败: " + e.getMessage() + ", 原始数据: " + t);
                        // 设置默认值避免插入失败
                        ps.setDate(1, safeParseDate("1970-01-01"));
                        ps.setString(2, "unknown");
                        ps.setString(3, "unknown");
                        ps.setString(4, "unknown_default");
                        ps.setLong(5, 0L);
                        ps.setTimestamp(6, new Timestamp(System.currentTimeMillis()));
                    }
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(100)
                        .withBatchIntervalMs(2000)
                        .withMaxRetries(5)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl(DORIS_URL)
                        .withDriverName("com.mysql.cj.jdbc.Driver")
                        .withUsername(USERNAME)
                        .withPassword(PASSWORD)
                        .build());
    }

    // 数据验证和清理方法
    private static String validateAndCleanDate(String date) {
        if (date == null || date.trim().isEmpty()) {
            return LocalDate.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd"));
        }
        // 简单的日期格式验证
        if (!date.matches("\\d{4}-\\d{2}-\\d{2}")) {
            return LocalDate.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd"));
        }
        return date;
    }

    private static String validateAndCleanPlatform(String platform) {
        if (platform == null || platform.trim().isEmpty()) {
            return "unknown";
        }
        String cleaned = platform.trim().toLowerCase();
        if (cleaned.length() > 100) {
            return cleaned.substring(0, 100);
        }
        return cleaned;
    }

    private static String validateAndCleanDeviceBrand(String deviceBrand) {
        if (deviceBrand == null || deviceBrand.trim().isEmpty()) {
            return "unknown";
        }
        String cleaned = deviceBrand.trim().toLowerCase();
        if (cleaned.length() > 200) {
            return cleaned.substring(0, 200);
        }
        return cleaned;
    }

    private static String validateAndCleanDeviceModel(String deviceBrand) {
        if (deviceBrand == null) return "unknown_default";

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
                if (deviceBrand.length() > 500) {
                    return deviceBrand.substring(0, 500);
                }
                return deviceBrand + "_Default";
        }
    }

    // 用户路径分析 Sink
    public static SinkFunction<Tuple3<String, String, Long>> createUserPathAnalysisSink() {
        String sql = "INSERT INTO user_path_analysis (date, path_sequence, visit_count, update_time) VALUES (?, ?, ?, ?)";
        return JdbcSink.sink(sql,
                (JdbcStatementBuilder<Tuple3<String, String, Long>>) (ps, t) -> {
                    ps.setDate(1, safeParseDate(t.f0));
                    ps.setString(2, t.f1);
                    ps.setLong(3, t.f2);
                    ps.setTimestamp(4, new Timestamp(System.currentTimeMillis()));
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(1000)
                        .withBatchIntervalMs(5000)
                        .withMaxRetries(3)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl(DORIS_URL)
                        .withDriverName("com.mysql.cj.jdbc.Driver")
                        .withUsername(USERNAME)
                        .withPassword(PASSWORD)
                        .build());
    }

    // 用户画像 Sink
    public static SinkFunction<Tuple3<String, String, String>> createUserProfileSink() {
        String sql = "INSERT INTO user_profile (date, user_id, login_days_count, has_purchase, has_search, has_browse, purchase_count, search_count, browse_count, last_login_time, update_time) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
        return JdbcSink.sink(sql,
                (JdbcStatementBuilder<Tuple3<String, String, String>>) (ps, t) -> {
                    // 这里需要根据实际数据结构进行解析
                    // 暂时设置为默认值，实际使用时需要根据具体数据结构调整
                    ps.setDate(1, safeParseDate(t.f0));
                    ps.setString(2, t.f1);
                    ps.setInt(3, 1); // 默认登录天数
                    ps.setBoolean(4, false);
                    ps.setBoolean(5, false);
                    ps.setBoolean(6, false);
                    ps.setInt(7, 0);
                    ps.setInt(8, 0);
                    ps.setInt(9, 0);
                    ps.setTimestamp(10, new Timestamp(System.currentTimeMillis()));
                    ps.setTimestamp(11, new Timestamp(System.currentTimeMillis()));
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(1000)
                        .withBatchIntervalMs(5000)
                        .withMaxRetries(3)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl(DORIS_URL)
                        .withDriverName("com.mysql.cj.jdbc.Driver")
                        .withUsername(USERNAME)
                        .withPassword(PASSWORD)
                        .build());
    }

}