package com.stream.realtime.flink;

import com.alibaba.fastjson2.JSONObject;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import com.stream.common.ConfigUtils;
import com.stream.common.EnvironmentSettingUtils;
import com.stream.common.KafkaUtils;
import com.stream.common.WaterMarkUtils;
import com.stream.realtime.flink.func.HBaseUserLookupFunction;
import com.stream.realtime.flink.func.MapConvertLogOriginAndGetDsTimeFunc;
import com.stream.realtime.flink.func.keyedProcessMargeFunc;
import lombok.SneakyThrows;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.util.Date;
import java.util.Map;

public class DbuKafkaLog {
    private static final String KAFKA_LOG_TOPIC = "realtime_v3_logs";
    private static final String KAFKA_BOTSTRAP_SERVERS = ConfigUtils.getString("kafka.bootstrap.servers");

    @SneakyThrows
    public static void main(String[] args) {
        System.setProperty("HADOOP_USER_NAME","root");
        Configuration conf = new Configuration();
        conf.setString("taskmanager.memory.managed.size", "8g");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
        EnvironmentSettingUtils.defaultParameter(env);

        CheckpointConfig checkpointConfig = env.getCheckpointConfig();
        checkpointConfig.setCheckpointStorage("file:///tmp/flink-checkpoints");

        DataStreamSource<String> originKafkaLogDs = env.fromSource(
                KafkaUtils.buildKafkaSecureSource(KAFKA_BOTSTRAP_SERVERS, KAFKA_LOG_TOPIC, new Date().toString(), OffsetsInitializer.earliest()),
                WaterMarkUtils.publicAssignWatermarkStrategy("ts", 5L),
                "_log_kafka_source_realtime_v3_logs"
        );

        // 转换JSON并关联HBase用户信息
        SingleOutputStreamOperator<JSONObject> behaviorWithUserInfo = originKafkaLogDs
                .map(new MapConvertLogOriginAndGetDsTimeFunc())
                .uid("_convertKafkaOrigin2JsonDs")
                .name("convertKafkaOrigin2JsonDs")
                // 将Gson JsonObject转换为FastJSON JSONObject（修复版本）
                .map(gsonJson -> {
                    JSONObject fastJson = new JSONObject();
                    for (Map.Entry<String, JsonElement> entry : gsonJson.entrySet()) {
                        String key = entry.getKey();
                        JsonElement value = entry.getValue();

                        if (value.isJsonPrimitive()) {
                            JsonPrimitive primitive = value.getAsJsonPrimitive();
                            if (primitive.isString()) {
                                fastJson.put(key, primitive.getAsString());
                            } else if (primitive.isNumber()) {
                                fastJson.put(key, primitive.getAsNumber());
                            } else if (primitive.isBoolean()) {
                                fastJson.put(key, primitive.getAsBoolean());
                            } else {
                                fastJson.put(key, value.toString());
                            }
                        } else if (value.isJsonNull()) {
                            fastJson.put(key, null);
                        } else {
                            // 对于JsonObject和JsonArray，直接存储为字符串或进一步处理
                            fastJson.put(key, value.toString());
                        }
                    }
                    return fastJson;
                })
                .uid("convertGsonToFastJson")
                .name("convertGsonToFastJson")
                // 关联HBase用户信息
                .flatMap(new HBaseUserLookupFunction())
                .uid("hbase_user_lookup")
                .name("hbase_user_lookup");

        // 打印关联后的数据
        behaviorWithUserInfo.print("行为数据+用户信息 ==> ");

        // 原有的处理逻辑（如果需要保留）
        SingleOutputStreamOperator<JsonObject> originalProcessStream = originKafkaLogDs
                .map(new MapConvertLogOriginAndGetDsTimeFunc())
                .uid("_original_convertKafkaOrigin2JsonDs")
                .name("original_convertKafkaOrigin2JsonDs");

        originalProcessStream.filter(data -> data.has("user_id") && data.has("ds"))
                .keyBy(data -> data.get("key_column").getAsString())
                .process(new keyedProcessMargeFunc())
                .print("原有处理逻辑 ==> ");

        env.execute("Kafka Log with HBase User Info");
    }
}