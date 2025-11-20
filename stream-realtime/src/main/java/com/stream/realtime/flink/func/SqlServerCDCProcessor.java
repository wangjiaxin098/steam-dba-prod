package com.stream.realtime.flink.func;

import com.alibaba.fastjson2.JSONObject;
import com.stream.realtime.flink.func.SensitiveWordUtils.AnalyzeService.AnalyzeResult;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;

/**
 * 用于处理 SQL Server CDC 数据，提取关键字段并进行敏感词分级
 */
public class SqlServerCDCProcessor {

    /**
     * 解析 CDC 数据，提取关键字段并执行敏感词检测
     */
    public static JSONObject process(JSONObject cdcData) {
        // 检查是否是CDC格式
        JSONObject dataToProcess = cdcData;
        if (cdcData.containsKey("after")) {
            dataToProcess = cdcData.getJSONObject("after");
            // 保留CDC操作信息
            dataToProcess.put("cdc_operation", cdcData.getString("op"));
            dataToProcess.put("cdc_timestamp", cdcData.getLong("ts_ms"));
        }

        // 提取评论表的关键字段
        String orderId = dataToProcess.getString("order_id");
        String userId = dataToProcess.getString("user_id");
        String commentContent = dataToProcess.getString("comment_content");

        // 检查必要字段
        if (userId == null || orderId == null) {
            return buildErrorResult("Missing required fields: user_id or order_id");
        }

        // 构建输出对象
        JSONObject result = new JSONObject();
        result.put("order_id", orderId);
        result.put("user_id", userId);
        result.put("comment_content", commentContent);

        // 添加其他可能存在的字段
        String[] possibleFields = {"product_id", "total_amount", "product_category",
                "product_name", "create_time", "update_time"};
        for (String field : possibleFields) {
            if (dataToProcess.containsKey(field)) {
                result.put(field, dataToProcess.get(field));
            }
        }

        result.put("process_timestamp", System.currentTimeMillis());

        // 敏感词检测（对评论内容进行）
        if (commentContent != null && !commentContent.trim().isEmpty()) {
            AnalyzeResult p0Result = SensitiveWordUtils.AnalyzeService.analyzeP0(commentContent);
            AnalyzeResult p1Result = SensitiveWordUtils.AnalyzeService.analyzeP1(commentContent);

            result.put("p0_sensitive_words", p0Result.sensitiveWords);
            result.put("p1_sensitive_words", p1Result.sensitiveWords);
            result.put("has_p0_sensitive", !p0Result.sensitiveWords.isEmpty() ? "1" : "0");
            result.put("has_p1_sensitive", !p1Result.sensitiveWords.isEmpty() ? "1" : "0");

            // 只在真正检测到敏感词时打印
            if (!p0Result.sensitiveWords.isEmpty() || !p1Result.sensitiveWords.isEmpty()) {
                System.out.println("检测到敏感词 - 用户ID: " + userId + ", P0: " + p0Result.sensitiveWords + ", P1: " + p1Result.sensitiveWords);
            }
        } else {
            result.put("p0_sensitive_words", new ArrayList<>());
            result.put("p1_sensitive_words", new ArrayList<>());
            result.put("has_p0_sensitive", "0");
            result.put("has_p1_sensitive", "0");
        }

        return result;
    }

    /**
     * 构建错误结果对象
     */
    private static JSONObject buildErrorResult(String errorMsg) {
        JSONObject error = new JSONObject();
        error.put("error", errorMsg);
        error.put("valid", false);
        error.put("error_timestamp", System.currentTimeMillis());
        return error;
    }
}