package com.stream.realtime.flink;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.google.gson.JsonElement;
import com.google.gson.JsonPrimitive;
import com.stream.common.ConfigUtils;
import com.stream.common.KafkaUtils;
import com.stream.common.WaterMarkUtils;
import com.ververica.cdc.connectors.postgres.PostgreSQLSource;
import com.ververica.cdc.connectors.sqlserver.SqlServerSource;
import com.ververica.cdc.debezium.DebeziumSourceFunction;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import com.ververica.cdc.connectors.base.options.StartupOptions;
import lombok.SneakyThrows;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.text.SimpleDateFormat;
import java.util.*;

public class three {

    private static final String KAFKA_TOPIC = "realtime_v3_logs";
    private static final String KAFKA_BOOTSTRAP = ConfigUtils.getString("kafka.bootstrap.servers");
    // Postgres / SqlServer connection values, 请根据你的环境调整
    private static final String PG_HOST = "localhost";
    private static final Integer PG_PORT = 5432;
    private static final String PG_DB = "spider_db";
    private static final String PG_USER = "postgres";
    private static final String PG_PASS = "Wangjiaxin0325";
    private static final String PG_TABLE = "public.user_profiles";

    private static final String SQLSERVER_HOST = "172.24.56.116";
    private static final Integer SQLSERVER_PORT = 1433;
    private static final String SQLSERVER_DB = "realtime_v3";
    private static final String SQLSERVER_USER = "sa";
    private static final String SQLSERVER_PASS = "Wangjiaxin0325";
    private static final String SQLSERVER_TABLE = "dbo.comment_info";

    @SneakyThrows
    public static void main(String[] args) {
        System.setProperty("HADOOP_USER_NAME", "root");

        Configuration conf = new Configuration();
        conf.setString("taskmanager.memory.managed.size", "4g");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
        env.setParallelism(1);

        CheckpointConfig checkpointConfig = env.getCheckpointConfig();
        checkpointConfig.setCheckpointStorage("file:///tmp/flink-checkpoints");
        env.enableCheckpointing(60000);

        // ---------------- Kafka 行为流 ----------------
        DataStreamSource<String> kafkaRaw = env.fromSource(
                KafkaUtils.buildKafkaSecureSource(KAFKA_BOOTSTRAP, KAFKA_TOPIC, new Date().toString(), OffsetsInitializer.earliest()),
                WaterMarkUtils.publicAssignWatermarkStrategy("ts", 5L),
                "_kafka_source"
        );

        SingleOutputStreamOperator<JSONObject> behaviorStream = kafkaRaw
                .map(new MapFunction<String, JSONObject>() {
                    @Override
                    public JSONObject map(String value) throws Exception {
                        // 假设 MapConvertLogOriginAndGetDsTimeFunc 的输出是 Gson JsonObject string 或者 Json string，
                        // 这里尽量兼容两种情况：如果已经是 fastjson 字符串则 parseObject。
                        try {
                            // 直接尝试解析为 JSONObject
                            JSONObject obj = JSON.parseObject(value);
                            obj.put("_source", "behavior");
                            return obj;
                        } catch (Exception ex) {
                            // 如果是Gson类型字符串（来自你已有func方法输出），尽量 fallback 为空结构体
                            JSONObject fallback = new JSONObject();
                            fallback.put("_source", "behavior");
                            fallback.put("raw", value);
                            return fallback;
                        }
                    }
                });

        // ---------------- Postgres user_profiles CDC ----------------
        Properties pgDebezium = new Properties();
        pgDebezium.put("snapshot.mode", "initial");
        pgDebezium.put("snapshot.fetch.size", "200");
        pgDebezium.put("decimal.handling.mode", "double");
        pgDebezium.put("plugin.name", "pgoutput");
        // slot 名称可自定义或使用默认

        DebeziumSourceFunction<String> pgSource = PostgreSQLSource.<String>builder()
                .hostname(PG_HOST)
                .port(PG_PORT)
                .database(PG_DB)
                .schemaList("public")
                .tableList(PG_TABLE)
                .username(PG_USER)
                .password(PG_PASS)
                .decodingPluginName("pgoutput")
                .debeziumProperties(pgDebezium)
                .deserializer(new JsonDebeziumDeserializationSchema())
                .build();

        DataStreamSource<String> pgRaw = env.addSource(pgSource, "_postgres_cdc_source");

        SingleOutputStreamOperator<JSONObject> profileStream = pgRaw
                .map(new MapFunction<String, JSONObject>() {
                    @Override
                    public JSONObject map(String value) throws Exception {
                        try {
                            JSONObject obj = JSON.parseObject(value);
                            // CDC 的 after 部分是实际行数据
                            JSONObject after = obj.getJSONObject("after");
                            if (after == null) {
                                // 可能是 snapshot read with op=r 包含 "payload" etc — but we try best-effort
                                after = obj;
                            }
                            JSONObject result = new JSONObject();
                            result.put("_source", "profile");
                            result.put("raw_cdc", obj);
                            // 抽取 user_id 到顶层，便于 union 后 keyBy
                            String userId = after != null ? after.getString("user_id") : null;
                            result.put("user_id", userId);
                            result.put("profile", after != null ? after : new JSONObject());
                            return result;
                        } catch (Exception e) {
                            System.err.println("Postgres parse error: " + e.getMessage());
                            JSONObject err = new JSONObject();
                            err.put("_source", "profile");
                            err.put("profile", new JSONObject());
                            return err;
                        }
                    }
                });

        // ---------------- SQLServer comment_info CDC ----------------
        Properties ssDebezium = new Properties();
        ssDebezium.put("snapshot.mode", "initial");
        ssDebezium.put("snapshot.fetch.size", "200");

        DebeziumSourceFunction<String> sqlServerSource = SqlServerSource.<String>builder()
                .hostname(SQLSERVER_HOST)
                .port(SQLSERVER_PORT)
                .username(SQLSERVER_USER)
                .password(SQLSERVER_PASS)
                .database(SQLSERVER_DB)
                .tableList(SQLSERVER_TABLE)
                .startupOptions(StartupOptions.initial())
                .debeziumProperties(ssDebezium)
                .deserializer(new JsonDebeziumDeserializationSchema())
                .build();

        DataStreamSource<String> sqlServerRaw = env.addSource(sqlServerSource, "_sqlserver_cdc_source");

        SingleOutputStreamOperator<JSONObject> commentStream = sqlServerRaw
                .map(new MapFunction<String, JSONObject>() {
                    @Override
                    public JSONObject map(String value) throws Exception {
                        try {
                            JSONObject obj = JSON.parseObject(value);
                            JSONObject after = obj.getJSONObject("after");
                            // after 包含 comment_info 行字段
                            JSONObject out = new JSONObject();
                            out.put("_source", "comment");
                            out.put("raw_cdc", obj);
                            if (after != null) {
                                out.put("user_id", after.getString("user_id"));
                                out.put("comment", after);
                                // 假设后续 P0/P1 标注已在CDCDataProcessFunction 里做，若没有，可以在这里解析
                                // 支持 has_p0_sensitive/has_p1_sensitive/p0_sensitive_words/p1_sensitive_words
                            } else {
                                // 更新或无 after 的情况
                                out.put("user_id", obj.getString("user_id"));
                                out.put("comment", new JSONObject());
                            }
                            return out;
                        } catch (Exception e) {
                            System.err.println("SqlServer parse error: " + e.getMessage());
                            JSONObject err = new JSONObject();
                            err.put("_source", "comment");
                            err.put("comment", new JSONObject());
                            return err;
                        }
                    }
                });

        // ---------------- 合并三流：统一结构并 union ----------------
        // 保证每个流都至少包含 user_id 字段（null 也可）
        SingleOutputStreamOperator<JSONObject> b = behaviorStream.map((MapFunction<JSONObject, JSONObject>) obj -> {
            if (!obj.containsKey("user_id")) {
                // 尝试从 nested 字段取 userId 或 user_key
                if (obj.containsKey("userId")) obj.put("user_id", obj.getString("userId"));
                else obj.put("user_id", obj.getString("uid")); // fallback
            }
            if (!obj.containsKey("_source")) obj.put("_source", "behavior");
            return obj;
        });

        SingleOutputStreamOperator<JSONObject> p = profileStream.map((MapFunction<JSONObject, JSONObject>) obj -> {
            if (!obj.containsKey("_source")) obj.put("_source", "profile");
            if (!obj.containsKey("user_id")) {
                JSONObject profile = obj.getJSONObject("profile");
                if (profile != null && profile.containsKey("user_id")) obj.put("user_id", profile.getString("user_id"));
            }
            return obj;
        });

        SingleOutputStreamOperator<JSONObject> c = commentStream.map((MapFunction<JSONObject, JSONObject>) obj -> {
            if (!obj.containsKey("_source")) obj.put("_source", "comment");
            if (!obj.containsKey("user_id")) {
                JSONObject comment = obj.getJSONObject("comment");
                if (comment != null && comment.containsKey("user_id")) obj.put("user_id", comment.getString("user_id"));
            }
            return obj;
        });

        // union requires same type
        DataStream<JSONObject> unified = b.union(p).union(c);

        // keyBy user_id（如果 user_id 为空，归到空键）
        SingleOutputStreamOperator<String> merged = unified
                .keyBy(obj -> {
                    String uid = obj.getString("user_id");
                    return uid == null ? "" : uid;
                })
                .process(new MergeUserStateFunction())
                .name("merge_user_state");

        // 输出最终 user_info_label JSON
        merged.print("最终 User Info Label ==> ");

        env.execute("Unified Three Stream Processing (behavior+profile+comment)");
    }

    /**
     * 合并状态并输出 JSON 的 KeyedProcessFunction
     * state: behaviorState (JSONObject), profileState (JSONObject), commentState (JSONObject)
     */
    public static class MergeUserStateFunction extends KeyedProcessFunction<String, JSONObject, String> {

        private transient ValueState<JSONObject> behaviorState;
        private transient ValueState<JSONObject> profileState;
        private transient ValueState<JSONObject> commentState;

        @Override
        public void open(Configuration parameters) throws Exception {
            ValueStateDescriptor<JSONObject> bDesc = new ValueStateDescriptor<>("behaviorState", JSONObject.class);
            ValueStateDescriptor<JSONObject> pDesc = new ValueStateDescriptor<>("profileState", JSONObject.class);
            ValueStateDescriptor<JSONObject> cDesc = new ValueStateDescriptor<>("commentState", JSONObject.class);
            behaviorState = getRuntimeContext().getState(bDesc);
            profileState = getRuntimeContext().getState(pDesc);
            commentState = getRuntimeContext().getState(cDesc);
        }

        @Override
        public void processElement(JSONObject value, Context ctx, Collector<String> out) throws Exception {
            String src = value.getString("_source");
            String userId = value.getString("user_id");
            if (userId == null || userId.isEmpty()) {
                userId = ctx.getCurrentKey(); // 可能是空字符串
            }

            if ("behavior".equals(src)) {
                // store latest behavior object (keep whole JSONObject)
                behaviorState.update(value);
            } else if ("profile".equals(src)) {
                profileState.update(value.getJSONObject("profile") != null ? value.getJSONObject("profile") : value);
            } else if ("comment".equals(src)) {
                commentState.update(value.getJSONObject("comment") != null ? value.getJSONObject("comment") : value);
            } else {
                // unknown source: 그냥 store as behavior fallback
                behaviorState.update(value);
            }

            // 每次更新都会尝试输出合并后的 user_info_label
            JSONObject merged = buildUserInfoLabel(userId, behaviorState.value(), profileState.value(), commentState.value());
            out.collect(JSON.toJSONString(merged));
        }

        /**
         * 构建符合要求的 user_info_label JSON 对象
         */
        private JSONObject buildUserInfoLabel(String userId, JSONObject behavior, JSONObject profile, JSONObject comment) {
            JSONObject result = new JSONObject();
            result.put("userid", userId == null ? "" : userId);

            // username & user_base_info from profile
            if (profile != null) {
                String username = profile.containsKey("username") ? profile.getString("username") : "";
                result.put("username", username);
                // 取出基本字段（按需扩展）
                JSONObject userBase = new JSONObject();
                String[] baseFields = new String[]{"birthday", "decade", "gender", "zodiac_sign", "weight", "height", "age", "phone", "email", "address", "is_vip"};
                for (String f : baseFields) {
                    if (profile.containsKey(f)) {
                        userBase.put(f, profile.get(f));
                    }
                }
                result.put("user_base_info", userBase);
            } else {
                result.put("username", "");
                result.put("user_base_info", new JSONObject());
            }

            // login_time - 从 behavior 中的 login_time 列表提取
            List<String> loginTimes = new ArrayList<>();
            if (behavior != null && behavior.containsKey("login_time")) {
                Object lt = behavior.get("login_time");
                if (lt instanceof List) {
                    for (Object o : (List) lt) {
                        loginTimes.add(o.toString());
                    }
                } else if (lt != null) {
                    loginTimes.add(lt.toString());
                }
            }
            if (loginTimes.isEmpty()) {
                // 如果没有，放入当前时间示例
                loginTimes.add(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()));
            }
            result.put("login_time", loginTimes);

            // consumption_level - 优先来自 profile 或 behavior 的字段
            String consumption = "lower";
            if (profile != null && profile.containsKey("consumption_level"))
                consumption = profile.getString("consumption_level");
            if (behavior != null && behavior.containsKey("consumption_level"))
                consumption = behavior.getString("consumption_level");
            result.put("consumption_level", consumption);

            // device_info / search_info / category_info 从 behavior
            result.put("device_info", behavior != null && behavior.containsKey("device_info") ? behavior.getJSONObject("device_info") : new JSONObject());
            result.put("search_info", behavior != null && behavior.containsKey("search_info") ? behavior.getJSONObject("search_info") : new JSONObject());
            result.put("category_info", behavior != null && behavior.containsKey("category_info") ? behavior.getJSONObject("category_info") : new JSONObject());

            // shoping_gender
            JSONObject shopping = new JSONObject();
            if (profile != null && profile.containsKey("gender")) {
                String g = profile.getString("gender");
                shopping.put("gender", g);
            } else {
                shopping.put("gender", "unknown");
            }
            // product_id 从 behavior 中的 shopping_id / cart / order 字段搜集（示例）
            List<String> productIds = new ArrayList<>();
            if (behavior != null) {
                if (behavior.containsKey("shopping_id")) {
                    Object pid = behavior.get("shopping_id");
                    if (pid instanceof List) {
                        for (Object o : (List) pid) productIds.add(o.toString());
                    } else if (pid != null) productIds.add(pid.toString());
                } else if (behavior.containsKey("product_id")) {
                    productIds.add(behavior.getString("product_id"));
                }
            }
            shopping.put("product_id", productIds);
            result.put("shoping_gender", shopping);

            // 敏感词检查：检查 comment 或行为是否带有 has_p0_sensitive / p0_sensitive_words
            String isCheck = "0";
            List<JSONObject> sensitiveList = new ArrayList<>();
            // 先从 comment（P0/P1标注优先）
            if (comment != null) {
                if ("1".equals(comment.getString("has_p0_sensitive")) || (comment.containsKey("p0_sensitive_words") && comment.getJSONArray("p0_sensitive_words") != null && !comment.getJSONArray("p0_sensitive_words").isEmpty())) {
                    isCheck = "1";
                    if (comment.containsKey("p0_sensitive_words")) {
                        for (Object o : comment.getJSONArray("p0_sensitive_words")) {
                            JSONObject item = new JSONObject();
                            item.put("trigger_time", comment.getString("comment_time") == null ? new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()) : comment.getString("comment_time"));
                            item.put("trigger_word", o);
                            item.put("orderid", comment.getString("order_id") == null ? "" : comment.getString("order_id"));
                            sensitiveList.add(item);
                        }
                    }
                }
                if ("1".equals(comment.getString("has_p1_sensitive")) || (comment.containsKey("p1_sensitive_words") && comment.getJSONArray("p1_sensitive_words") != null && !comment.getJSONArray("p1_sensitive_words").isEmpty())) {
                    isCheck = "1";
                    if (comment.containsKey("p1_sensitive_words")) {
                        for (Object o : comment.getJSONArray("p1_sensitive_words")) {
                            JSONObject item = new JSONObject();
                            item.put("trigger_time", comment.getString("comment_time") == null ? new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()) : comment.getString("comment_time"));
                            item.put("trigger_word", o);
                            item.put("orderid", comment.getString("order_id") == null ? "" : comment.getString("order_id"));
                            sensitiveList.add(item);
                        }
                    }
                }
            }
            // 若 behavior 中有敏感词（作补充）
            if (behavior != null) {
                if (behavior.containsKey("p0_sensitive_words")) {
                    isCheck = "1";
                    for (Object o : behavior.getJSONArray("p0_sensitive_words")) {
                        JSONObject item = new JSONObject();
                        item.put("trigger_time", behavior.getString("ts") == null ? new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()) : behavior.getString("ts"));
                        item.put("trigger_word", o);
                        item.put("orderid", behavior.getString("order_id") == null ? "" : behavior.getString("order_id"));
                        sensitiveList.add(item);
                    }
                }
                if (behavior.containsKey("p1_sensitive_words")) {
                    isCheck = "1";
                    for (Object o : behavior.getJSONArray("p1_sensitive_words")) {
                        JSONObject item = new JSONObject();
                        item.put("trigger_time", behavior.getString("ts") == null ? new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()) : behavior.getString("ts"));
                        item.put("trigger_word", o);
                        item.put("orderid", behavior.getString("order_id") == null ? "" : behavior.getString("order_id"));
                        sensitiveList.add(item);
                    }
                }
            }

            result.put("is_check_sensitive_comment", isCheck);
            result.put("sensitive_word", sensitiveList);

            // ds / ts
            result.put("ds", new SimpleDateFormat("yyyyMMdd").format(new Date()));
            result.put("ts", System.currentTimeMillis());

            return result;
        }
    }
}


