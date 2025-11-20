package com.stream.realtime.lululemon.API2.utis;

import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

/**
 * Doris工具类
 */
public class DorisUtils {
    
    // Doris连接配置
    public static final String DORIS_FE_NODES = "172.24.56.116:8030";
    public static final String DORIS_DATABASE = "spider_db";
    public static final String DORIS_USERNAME = "root";
    public static final String DORIS_PASSWORD = "123456";
    
    /**
     * 创建区域访问统计报表表 - 包含城市和运营商
     */
    public static void createProvinceReportTable(StreamTableEnvironment tableEnv) {
        String createTableSQL = "CREATE TABLE IF NOT EXISTS province_visit_report (" +
                "`stat_date` STRING, " +
                "`province_name` STRING, " +
                "`city_name` STRING, " +
                "`isp_type` STRING, " +
                "`total_visits` BIGINT, " +
                "`update_time` TIMESTAMP(3)" +
                ") " +
                "WITH (" +
                "  'connector' = 'doris', " +
                "  'fenodes' = '" + DORIS_FE_NODES + "', " +
                "  'table.identifier' = '" + DORIS_DATABASE + ".province_visit_report', " +
                "  'username' = '" + DORIS_USERNAME + "', " +
                "  'password' = '" + DORIS_PASSWORD + "', " +
                "  'sink.buffer-flush.max-rows' = '1000', " +
                "  'sink.buffer-flush.interval' = '10s', " +
                "  'sink.properties.format' = 'json', " +
                "  'sink.properties.read_json_by_line' = 'true'" +
                ")";
        
        tableEnv.executeSql(createTableSQL);
        System.out.println("Doris报表表创建成功: province_visit_report");
    }
}