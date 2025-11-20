package com.stream.realtime.flink.func;

import com.alibaba.fastjson2.JSONObject;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 三流关联处理函数：Kafka日志 + HBase用户信息 + SQLServer评论数据
 */
public class ThreeStreamJoinProcessFunction extends KeyedCoProcessFunction<String, JSONObject, JSONObject, JSONObject> {

    // 侧输出流用于输出关联异常数据 - 改为public static
    public static final OutputTag<JSONObject> missingUserTag = new OutputTag<JSONObject>("missing-user"){};
    public static final OutputTag<JSONObject> timeoutTag = new OutputTag<JSONObject>("timeout-data"){};

    // 状态存储：用户基础信息、评论数据
    private ValueState<JSONObject> userProfileState;
    private MapState<String, JSONObject> commentState;
    private ValueState<Long> timerState;

    // 关联超时时间（5分钟）
    private final long joinTimeout = TimeUnit.MINUTES.toMillis(5);

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        // 初始化用户画像状态（来自HBase）
        ValueStateDescriptor<JSONObject> userStateDesc = new ValueStateDescriptor<>(
                "user-profile-state",
                Types.GENERIC(JSONObject.class)
        );
        userProfileState = getRuntimeContext().getState(userStateDesc);

        // 初始化评论状态（存储最近评论）
        MapStateDescriptor<String, JSONObject> commentStateDesc = new MapStateDescriptor<>(
                "comment-state",
                Types.STRING,
                Types.GENERIC(JSONObject.class)
        );
        commentState = getRuntimeContext().getMapState(commentStateDesc);

        // 定时器状态
        ValueStateDescriptor<Long> timerStateDesc = new ValueStateDescriptor<>(
                "timer-state",
                Types.LONG
        );
        timerState = getRuntimeContext().getState(timerStateDesc);
    }

    /**
     * 处理流1：Kafka用户行为日志（已关联HBase用户信息）
     */
    @Override
    public void processElement1(JSONObject behaviorWithUser, Context ctx, Collector<JSONObject> out) throws Exception {
        String userId = ctx.getCurrentKey();

        // 添加调试信息
        System.out.println("=== 处理行为数据 ===");
        System.out.println("用户ID: " + userId);
        System.out.println("包含用户基础信息: " + behaviorWithUser.containsKey("user_base_info"));

        // 检查是否包含用户基础信息
        if (!behaviorWithUser.containsKey("user_base_info") ||
                behaviorWithUser.getJSONObject("user_base_info") == null) {
            // 用户信息缺失，输出到侧流
            ctx.output(missingUserTag, behaviorWithUser);
            return;
        }

        // 设置处理时间定时器用于超时清理
        long currentTime = ctx.timerService().currentProcessingTime();
        long timerTime = currentTime + joinTimeout;
        ctx.timerService().registerProcessingTimeTimer(timerTime);
        timerState.update(timerTime);

        // 存储用户信息到状态
        userProfileState.update(behaviorWithUser.getJSONObject("user_base_info"));

        // 尝试与评论数据关联
        processJoinedData(userId, behaviorWithUser, out);
    }

    /**
     * 处理流2：SQLServer评论数据
     */
    @Override
    public void processElement2(JSONObject commentData, Context ctx, Collector<JSONObject> out) throws Exception {
        System.out.println("=== ThreeStreamJoin处理评论数据 ===");
        System.out.println("评论数据格式: " + commentData.keySet());

        String userId = commentData.getString("user_id");
        String orderId = commentData.getString("order_id");

        System.out.println("用户ID: " + userId);
        System.out.println("订单ID: " + orderId);
        System.out.println("评论内容: " + commentData.getString("comment_content"));
        System.out.println("敏感词标记 - P0: " + commentData.getString("has_p0_sensitive"));
        System.out.println("敏感词标记 - P1: " + commentData.getString("has_p1_sensitive"));

        if (commentData.containsKey("p0_sensitive_words")) {
            System.out.println("P0敏感词列表: " + commentData.getJSONArray("p0_sensitive_words"));
        }
        if (commentData.containsKey("p1_sensitive_words")) {
            System.out.println("P1敏感词列表: " + commentData.getJSONArray("p1_sensitive_words"));
        }

        // 存储处理后的评论数据
        if (orderId == null) {
            orderId = String.valueOf(System.currentTimeMillis());
        }
        commentState.put(orderId, commentData);

        // 设置定时器
        long currentTime = ctx.timerService().currentProcessingTime();
        long timerTime = currentTime + joinTimeout;
        ctx.timerService().registerProcessingTimeTimer(timerTime);
        timerState.update(timerTime);

        // 获取用户信息并尝试关联
        JSONObject userInfo = userProfileState.value();
        if (userInfo != null) {
            JSONObject baseBehavior = new JSONObject();
            baseBehavior.put("user_id", userId);
            baseBehavior.put("user_base_info", userInfo);
            baseBehavior.put("event_type", "comment_trigger");
            baseBehavior.put("order_id", orderId);

            processJoinedData(userId, baseBehavior, out);
        } else {
            System.out.println("=== 用户信息尚未到达，评论数据暂存 ===");
        }
    }

    /**
     * 处理关联后的数据
     */
    private void processJoinedData(String userId, JSONObject behaviorData, Collector<JSONObject> out) throws Exception {
        JSONObject userInfo = userProfileState.value();

        if (userInfo == null) {
            return;
        }

        // 创建最终输出对象
        JSONObject result = new JSONObject();
        result.put("user_id", userId);
        result.put("user_base_info", userInfo);
        result.put("behavior_data", behaviorData);
        result.put("join_timestamp", System.currentTimeMillis());

        // 处理评论数据和敏感词检测 - 关键修改：将敏感词信息直接放入behavior_data
        processCommentsAndSensitiveWords(userId, result);

        // 输出关联结果
        out.collect(result);
    }

    /**
     * 处理评论数据和敏感词检测 - 关键修改
     */
    private void processCommentsAndSensitiveWords(String userId, JSONObject result) throws Exception {
        JSONObject behaviorData = result.getJSONObject("behavior_data");
        boolean hasSensitiveComment = false;

        // 遍历所有评论数据，合并敏感词信息
        for (Map.Entry<String, JSONObject> entry : commentState.entries()) {
            JSONObject comment = entry.getValue();

            // 检查敏感词
            String hasP0 = comment.getString("has_p0_sensitive");
            String hasP1 = comment.getString("has_p1_sensitive");

            // 检查敏感词数组
            boolean hasP0Words = comment.containsKey("p0_sensitive_words") &&
                    comment.getJSONArray("p0_sensitive_words") != null &&
                    !comment.getJSONArray("p0_sensitive_words").isEmpty();
            boolean hasP1Words = comment.containsKey("p1_sensitive_words") &&
                    comment.getJSONArray("p1_sensitive_words") != null &&
                    !comment.getJSONArray("p1_sensitive_words").isEmpty();

            // 如果任一条件满足，则认为有敏感词
            if ("1".equals(hasP0) || "1".equals(hasP1) || hasP0Words || hasP1Words) {
                hasSensitiveComment = true;

                // 合并敏感词信息到 behavior_data
                if (hasP0Words) {
                    behaviorData.put("p0_sensitive_words", comment.get("p0_sensitive_words"));
                }
                if (hasP1Words) {
                    behaviorData.put("p1_sensitive_words", comment.get("p1_sensitive_words"));
                }

                // 设置标记字段
                behaviorData.put("has_p0_sensitive", ("1".equals(hasP0) || hasP0Words) ? "1" : "0");
                behaviorData.put("has_p1_sensitive", ("1".equals(hasP1) || hasP1Words) ? "1" : "0");

                if (comment.containsKey("order_id")) {
                    behaviorData.put("order_id", comment.get("order_id"));
                }

                break; // 找到一个敏感评论就退出循环
            }
        }

        // 设置敏感词检测标记
        result.put("is_check_sensitive_comment", hasSensitiveComment ? "1" : "0");

        // 设置消费等级等其他标签
        setUserLabels(result, userProfileState.value());
    }
    /**
     * 设置用户标签（基于用户基础信息）
     */
    private void setUserLabels(JSONObject result, JSONObject userInfo) {
        if (userInfo == null) return;

        // 消费等级判断（示例逻辑）
        String consumptionLevel = "lower";
        Double monthlyExpense = userInfo.getDouble("monthly_expense");
        if (monthlyExpense != null) {
            if (monthlyExpense > 5000) consumptionLevel = "high";
            else if (monthlyExpense > 2000) consumptionLevel = "media";
        }
        result.put("consumption_level", consumptionLevel);

        // 购物性别标签
        JSONObject shoppingGender = new JSONObject();
        String gender = userInfo.getString("gender");
        if (gender != null) {
            if ("男".equals(gender) || "male".equalsIgnoreCase(gender)) {
                shoppingGender.put("gender", "男性用户");
            } else if ("女".equals(gender) || "female".equalsIgnoreCase(gender)) {
                shoppingGender.put("gender", "女性用户");
            } else {
                shoppingGender.put("gender", "家庭用户");
            }
        } else {
            shoppingGender.put("gender", "家庭用户");
        }
        shoppingGender.put("shopping_id", new ArrayList<String>());
        result.put("shopping_gender", shoppingGender);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<JSONObject> out) throws Exception {
        // 超时清理状态
        Long storedTimer = timerState.value();
        if (storedTimer != null && timestamp >= storedTimer) {
            userProfileState.clear();
            commentState.clear();
            timerState.clear();

            // 输出超时信息到侧流
            JSONObject timeoutInfo = new JSONObject();
            timeoutInfo.put("user_id", ctx.getCurrentKey());
            timeoutInfo.put("timeout_timestamp", timestamp);
            timeoutInfo.put("reason", "join_timeout");
            ctx.output(timeoutTag, timeoutInfo);
        }
    }
}