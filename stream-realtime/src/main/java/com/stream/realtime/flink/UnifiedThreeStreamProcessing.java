package com.stream.realtime.flink;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.stream.common.ConfigUtils;
import com.stream.common.KafkaUtils;
import com.stream.common.WaterMarkUtils;
import com.stream.realtime.flink.func.DorisSink;
import com.ververica.cdc.connectors.base.options.StartupOptions;
import com.ververica.cdc.connectors.postgres.PostgreSQLSource;
import com.ververica.cdc.connectors.sqlserver.SqlServerSource;
import com.ververica.cdc.debezium.DebeziumSourceFunction;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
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

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.text.SimpleDateFormat;
import java.util.*;

public class UnifiedThreeStreamProcessing {

    // Kafka配置
    private static final String KAFKA_LOG_TOPIC = "realtime_v3_logs";
    private static final String KAFKA_BOOTSTRAP_SERVERS = ConfigUtils.getString("kafka.bootstrap.servers");

    // PostgreSQL 配置
    private static final String PG_HOST = "localhost";
    private static final Integer PG_PORT = 5432;
    private static final String PG_DB = "spider_db";
    private static final String PG_USER = "postgres";
    private static final String PG_PASS = "Wangjiaxin0325";
    private static final String PG_TABLE = "public.user_profiles";

    // SQLServer 配置
    private static final String SQLSERVER_HOST = "172.24.56.116";
    private static final Integer SQLSERVER_PORT = 1433;
    private static final String SQLSERVER_DB = "realtime_v3";
    private static final String SQLSERVER_USER = "sa";
    private static final String SQLSERVER_PASS = "Wangjiaxin0325";
    private static final String SQLSERVER_TABLE = "dbo.comment_info";

    // 敏感词文件路径
    private static final String SENSITIVE_WORD_FILE = "/mnt/D/ider/2301user/steam-dba-prod/stream-realtime/src/main/resources/suspected-sensitive-words.txt";

    // P0 / P1 字典
    private static volatile Set<String> P0_DICT = Collections.emptySet();
    private static volatile Set<String> P1_DICT = Collections.emptySet();

    @SneakyThrows
    public static void main(String[] args) {
        System.setProperty("HADOOP_USER_NAME", "root");

        // ---------------- 初始化敏感词 ----------------
        P0_DICT = loadSensitiveWordFile(SENSITIVE_WORD_FILE);
        P1_DICT = buildDefaultP1Dictionary();

        Configuration conf = new Configuration();
        conf.setString("taskmanager.memory.managed.size", "4g");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
        env.setParallelism(1);

        CheckpointConfig checkpointConfig = env.getCheckpointConfig();
        checkpointConfig.setCheckpointStorage("file:///tmp/flink-checkpoints");
        env.enableCheckpointing(60000);

        // ---------------- Kafka 行为流 ----------------
        DataStreamSource<String> kafkaRaw = env.fromSource(
                KafkaUtils.buildKafkaSecureSource(KAFKA_BOOTSTRAP_SERVERS, KAFKA_LOG_TOPIC, new Date().toString(), OffsetsInitializer.earliest()),
                WaterMarkUtils.publicAssignWatermarkStrategy("ts", 5L),
                "_kafka_source"
        );

        SingleOutputStreamOperator<JSONObject> behaviorStream = kafkaRaw
                .map((MapFunction<String, JSONObject>) value -> {
                    try {
                        JSONObject obj = JSON.parseObject(value);
                        obj.put("_source", "behavior");
                        return obj;
                    } catch (Exception ex) {
                        JSONObject fallback = new JSONObject();
                        fallback.put("_source", "behavior");
                        fallback.put("raw", value);
                        return fallback;
                    }
                });

        // ---------------- Postgres CDC ----------------
        Properties pgDebezium = new Properties();
        pgDebezium.put("snapshot.mode", "initial");
        pgDebezium.put("decimal.handling.mode", "double");
        pgDebezium.put("plugin.name", "pgoutput");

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
                .map((MapFunction<String, JSONObject>) value -> {
                    try {
                        JSONObject obj = JSON.parseObject(value);
                        JSONObject after = obj.getJSONObject("after");
                        JSONObject result = new JSONObject();
                        result.put("_source", "profile");
                        result.put("raw_cdc", obj);
                        String userId = after != null ? after.getString("user_id") : null;
                        result.put("user_id", userId);
                        result.put("profile", after != null ? after : new JSONObject());
                        return result;
                    } catch (Exception e) {
                        JSONObject err = new JSONObject();
                        err.put("_source", "profile");
                        err.put("profile", new JSONObject());
                        return err;
                    }
                });

        // ---------------- SQLServer CDC ----------------
        Properties ssDebezium = new Properties();
        ssDebezium.put("snapshot.mode", "initial");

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
                .map((MapFunction<String, JSONObject>) value -> {
                    try {
                        JSONObject obj = JSON.parseObject(value);
                        JSONObject after = obj.getJSONObject("after");
                        JSONObject out = new JSONObject();
                        out.put("_source", "comment");
                        out.put("raw_cdc", obj);
                        if (after != null) {
                            out.put("user_id", after.getString("user_id"));
                            out.put("comment_content", after.getString("user_comment"));
                            out.put("order_id", after.getString("order_id"));
                            out.put("is_insulting", after.get("is_insulting"));
                            out.put("ds", after.getString("ds"));
                            out.put("ts", after.getString("ts"));
                        } else {
                            out.put("user_id", obj.getString("user_id"));
                        }
                        return out;
                    } catch (Exception e) {
                        JSONObject err = new JSONObject();
                        err.put("_source", "comment");
                        err.put("comment", new JSONObject());
                        return err;
                    }
                });

        // ---------------- 合并三流 ----------------
        SingleOutputStreamOperator<JSONObject> b = behaviorStream.map(obj -> {
            if (!obj.containsKey("user_id")) {
                if (obj.containsKey("userId")) obj.put("user_id", obj.getString("userId"));
                else if (obj.containsKey("uid")) obj.put("user_id", obj.getString("uid"));
                else obj.put("user_id", "");
            }
            if (!obj.containsKey("_source")) obj.put("_source", "behavior");
            return obj;
        });

        SingleOutputStreamOperator<JSONObject> p = profileStream.map(obj -> {
            if (!obj.containsKey("_source")) obj.put("_source", "profile");
            if (!obj.containsKey("user_id")) {
                JSONObject profile = obj.getJSONObject("profile");
                if (profile != null && profile.containsKey("user_id")) obj.put("user_id", profile.getString("user_id"));
                else obj.put("user_id", "");
            }
            return obj;
        });

        SingleOutputStreamOperator<JSONObject> c = commentStream.map(obj -> {
            if (!obj.containsKey("_source")) obj.put("_source", "comment");
            if (!obj.containsKey("user_id")) obj.put("user_id", "");
            return obj;
        });

        DataStream<JSONObject> unified = b.union(p).union(c);

        SingleOutputStreamOperator<String> merged = unified
                .keyBy(obj -> {
                    String uid = obj.getString("user_id");
                    return uid == null ? "" : uid;
                })
                .process(new MergeUserStateFunction())
                .name("merge_user_state");

        merged.print("最终 User Info Label ==> ");

        env.execute("Unified Three Stream Processing (behavior+profile+comment)");

        // 写入 Doris
        merged
                .map(DorisSink::toDorisJson)  // 转成 JSON 字符串
                .addSink(new DorisSink())
                .name("doris_sink");

    }

    // ==================== 敏感词方法 ====================
    private static Set<String> loadSensitiveWordFile(String filePath) {
        Set<String> words = new HashSet<>();
        Path path = Paths.get(filePath);
        if (!Files.exists(path)) return words;
        try (BufferedReader br = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            String line;
            while ((line = br.readLine()) != null) {
                line = line.trim();
                if (!line.isEmpty()) words.add(line);
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
        return words;
    }

    private static Set<String> buildDefaultP1Dictionary() {
        Set<String> p1 = new HashSet<>();
        // 默认攻击词示例
        p1.add("fuck");
        p1.add("shit");
        p1.add("bitch");
        // 可继续添加
        return p1;
    }

    // ==================== MergeUserStateFunction ====================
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
            if (userId == null || userId.isEmpty()) userId = ctx.getCurrentKey();

            if ("behavior".equals(src)) behaviorState.update(value);
            else if ("profile".equals(src)) profileState.update(value.getJSONObject("profile") != null ? value.getJSONObject("profile") : value);
            else if ("comment".equals(src)) {
                JSONObject standardized = new JSONObject();
                standardized.putAll(value);
                commentState.update(standardized);
            } else behaviorState.update(value);

            JSONObject merged = buildUserInfoLabel(userId, behaviorState.value(), profileState.value(), commentState.value());
            out.collect(JSON.toJSONString(merged));
        }

        private JSONObject buildUserInfoLabel(String userId, JSONObject behavior, JSONObject profile, JSONObject comment) {
            JSONObject result = new JSONObject();
            result.put("userid", userId == null ? "" : userId);

            // ---------------- 用户基础信息 ----------------
            if (profile != null) {
                result.put("username", profile.getString("username") == null ? "" : profile.getString("username"));
                JSONObject userBase = new JSONObject();
                String[] baseFields = new String[]{"birthday", "decade", "gender", "zodiac_sign", "weight", "height", "age", "phone", "email", "address", "is_vip"};
                for (String f : baseFields) if (profile.containsKey(f)) userBase.put(f, profile.get(f));
                result.put("user_base_info", userBase);
            } else {
                result.put("username", "");
                result.put("user_base_info", new JSONObject());
            }

            // ---------------- 登录时间 ----------------
            List<String> loginTimes = new ArrayList<>();
            if (behavior != null && behavior.containsKey("login_time")) {
                Object lt = behavior.get("login_time");
                if (lt instanceof List) for (Object o : (List<?>) lt) loginTimes.add(o.toString());
                else if (lt != null) loginTimes.add(lt.toString());
            }
            if (loginTimes.isEmpty()) loginTimes.add(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()));
            result.put("login_time", loginTimes);

            // ---------------- 消费等级 ----------------
            String consumption = "lower";
            if (profile != null && profile.containsKey("consumption_level")) consumption = profile.getString("consumption_level");
            if (behavior != null && behavior.containsKey("consumption_level")) consumption = behavior.getString("consumption_level");
            result.put("consumption_level", consumption);

            // ---------------- 设备信息 ----------------
            JSONObject deviceInfo = new JSONObject();
            if (behavior != null) {
                if (behavior.containsKey("device")) deviceInfo = behavior.getJSONObject("device");
                if (behavior.containsKey("network")) deviceInfo.put("network", behavior.getJSONObject("network").getString("net"));
            }
            result.put("device_info", deviceInfo);

            // ---------------- 搜索信息 ----------------
            JSONObject searchInfo = new JSONObject();
            if (behavior != null && "search".equalsIgnoreCase(behavior.getString("opa"))) {
                if (behavior.containsKey("keyword")) searchInfo.put("keyword", behavior.getString("keyword"));
                if (behavior.containsKey("ts")) searchInfo.put("ts", behavior.getLong("ts"));
            }
            result.put("search_info", searchInfo);

            // ---------------- 品类信息 ----------------
            JSONObject categoryInfo = new JSONObject();
            if (behavior != null) {
                if (behavior.containsKey("product_category")) categoryInfo.put("category_name", behavior.getString("product_category"));
                if (behavior.containsKey("page_category")) categoryInfo.put("page_category", behavior.getString("page_category"));
            }
            result.put("category_info", categoryInfo);

            // ---------------- 购物性别 ----------------
            result.put("shoping_gender", computeShoppingGender(behavior, profile));

            // ---------------- 敏感词检查 ----------------
            String isCheck = "0";
            List<JSONObject> sensitiveList = new ArrayList<>();
            if (comment != null) {
                String commentText = comment.getString("comment_content") == null ? "" : comment.getString("comment_content");
                boolean isInsultingFlag = false;
                Object isInsObj = comment.get("is_insulting");
                if (isInsObj != null) {
                    if (isInsObj instanceof Boolean) isInsultingFlag = (Boolean) isInsObj;
                    else if (isInsObj instanceof Number) isInsultingFlag = ((Number) isInsObj).intValue() != 0;
                    else isInsultingFlag = "true".equalsIgnoreCase(isInsObj.toString());
                }

                // P0 检查
                for (String w : P0_DICT) {
                    if (w == null || w.isEmpty()) continue;
                    if (commentText.contains(w)) {
                        isCheck = "1";
                        JSONObject item = new JSONObject();
                        item.put("trigger_time", comment.containsKey("ds") ? comment.getString("ds") : new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()));
                        item.put("trigger_word", w);
                        item.put("orderid", comment.getString("order_id") == null ? "" : comment.getString("order_id"));
                        sensitiveList.add(item);
                    }
                }

                // P1 检查
                if (isInsultingFlag) {
                    isCheck = "1";
                    for (String w : P1_DICT) {
                        if (w == null || w.isEmpty()) continue;
                        if (commentText.contains(w)) {
                            JSONObject item = new JSONObject();
                            item.put("trigger_time", comment.containsKey("ds") ? comment.getString("ds") : new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()));
                            item.put("trigger_word", w);
                            item.put("orderid", comment.getString("order_id") == null ? "" : comment.getString("order_id"));
                            sensitiveList.add(item);
                        }
                    }
                    if (sensitiveList.isEmpty()) {
                        JSONObject item = new JSONObject();
                        item.put("trigger_time", comment.containsKey("ds") ? comment.getString("ds") : new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()));
                        item.put("trigger_word", commentText);
                        item.put("orderid", comment.getString("order_id") == null ? "" : comment.getString("order_id"));
                        sensitiveList.add(item);
                    }
                } else {
                    for (String w : P1_DICT) {
                        if (w == null || w.isEmpty()) continue;
                        if (commentText.contains(w)) {
                            isCheck = "1";
                            JSONObject item = new JSONObject();
                            item.put("trigger_time", comment.containsKey("ds") ? comment.getString("ds") : new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()));
                            item.put("trigger_word", w);
                            item.put("orderid", comment.getString("order_id") == null ? "" : comment.getString("order_id"));
                            sensitiveList.add(item);
                        }
                    }
                }
            }

            result.put("is_check_sensitive_comment", isCheck);
            result.put("sensitive_word", sensitiveList);

            result.put("ds", new SimpleDateFormat("yyyyMMdd").format(new Date()));
            result.put("ts", System.currentTimeMillis());

            return result;
        }

        private JSONObject computeShoppingGender(JSONObject behavior, JSONObject profile) {
            JSONObject genderResult = new JSONObject();

            if (profile != null && profile.containsKey("gender") && !"unknown".equalsIgnoreCase(profile.getString("gender"))) {
                genderResult.put("gender", profile.getString("gender"));
            } else {
                Map<String, Double> scoreMap = new HashMap<>();
                scoreMap.put("female", 0.0);
                scoreMap.put("male", 0.0);
                scoreMap.put("family", 0.0);

                List<JSONObject> behaviors = new ArrayList<>();
                if (behavior != null) {
                    if (behavior.containsKey("behavior_list")) behaviors = behavior.getObject("behavior_list", List.class);
                    else behaviors.add(behavior);
                }

                int totalPurchases = 0;
                int familyPurchases = 0;

                for (JSONObject b : behaviors) {
                    String category = b.getString("product_category");
                    String action = b.getString("action");
                    double weight = 0;
                    if ("purchase".equalsIgnoreCase(action)) weight = 0.5;
                    else if ("add_to_cart".equalsIgnoreCase(action) || "favorite".equalsIgnoreCase(action)) weight = 0.3;
                    else if ("view".equalsIgnoreCase(action) || "browse".equalsIgnoreCase(action)) weight = 0.2;

                    if (category != null) {
                        if (category.matches("女装|女士精品|女鞋|美容护肤|美体|精油|女士内衣|家居服|饰品|孕妇装|童鞋|童装|尿片")) {
                            scoreMap.put("female", scoreMap.get("female") + weight);
                            if ("purchase".equalsIgnoreCase(action)) totalPurchases++;
                        } else if (category.matches("男装|男鞋|运动服|运动鞋|游戏装备|电玩")) {
                            scoreMap.put("male", scoreMap.get("male") + weight);
                            if ("purchase".equalsIgnoreCase(action)) totalPurchases++;
                        } else if (category.matches("家居用品|厨房电器|生活电器|收纳整理|儿童用品|家庭保健")) {
                            scoreMap.put("family", scoreMap.get("family") + weight);
                            if ("purchase".equalsIgnoreCase(action)) {
                                totalPurchases++;
                                familyPurchases++;
                            }
                        }
                    }
                }

                double familyRatio = totalPurchases > 0 ? (familyPurchases * 1.0 / totalPurchases) : 0;
                double femaleScore = scoreMap.get("female");
                double maleScore = scoreMap.get("male");
                double genderDiffPercent = (femaleScore + maleScore) > 0 ? Math.abs(femaleScore - maleScore) / (femaleScore + maleScore) * 100 : 0;

                if (femaleScore > maleScore * 1.1) genderResult.put("gender", "female");
                else if (maleScore > femaleScore * 1.1) genderResult.put("gender", "male");
                else if (familyRatio >= 0.3 && genderDiffPercent <= 10) genderResult.put("gender", "family");
                else genderResult.put("gender", "unknown");
            }

            // product_id
            List<String> productIds = new ArrayList<>();
            if (behavior != null) {
                if (behavior.containsKey("shopping_id")) {
                    Object pid = behavior.get("shopping_id");
                    if (pid instanceof List) for (Object o : (List<?>) pid) productIds.add(o.toString());
                    else if (pid != null) productIds.add(pid.toString());
                } else if (behavior.containsKey("product_id")) productIds.add(behavior.getString("product_id"));
            }
            genderResult.put("product_id", productIds);

            return genderResult;
        }

    }
}
