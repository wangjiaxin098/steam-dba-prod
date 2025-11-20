package com.stream.realtime.flink;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.stream.realtime.flink.func.CDCDataProcessFunction;
import com.ververica.cdc.connectors.base.options.StartupOptions;
import com.ververica.cdc.connectors.sqlserver.SqlServerSource;
import com.ververica.cdc.debezium.DebeziumSourceFunction;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import com.stream.realtime.flink.func.SqlServerCDCProcessor;
import lombok.SneakyThrows;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.OutputTag;

import java.util.Properties;

public class SqlServerCommentInfoCDC {

    // 定义侧输出流用于处理异常数据
    private static final OutputTag<JSONObject> ERROR_TAG = new OutputTag<JSONObject>("error-stream"){};
    private static final OutputTag<JSONObject> INVALID_DATA_TAG = new OutputTag<JSONObject>("invalid-data-stream"){};

    @SneakyThrows
    public static void main(String[] args) {
        System.setProperty("HADOOP_USER_NAME","root");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 禁用检查点避免 HDFS 依赖
        env.disableOperatorChaining();
        env.setParallelism(1);

        Properties debeziumProperties = new Properties();
        debeziumProperties.put("snapshot.mode", "initial");
        debeziumProperties.put("database.history.store.only.monitored.tables.ddl", "true");
        debeziumProperties.put("snapshot.locking.mode", "none");
        debeziumProperties.put("snapshot.fetch.size", 200);
        debeziumProperties.put("connect.timeout.ms", "10000");
        debeziumProperties.put("connect.backoff.max.delay.ms", "10000");

        DebeziumSourceFunction<String> sqlServerSource = SqlServerSource.<String>builder()
                .hostname("172.24.56.116")
                .port(1433)
                .username("sa")
                .password("Wangjiaxin0325")
                .database("realtime_v3")
                .tableList("dbo.comment_info")
                .startupOptions(StartupOptions.initial())
                .debeziumProperties(debeziumProperties)
                .deserializer(new JsonDebeziumDeserializationSchema())
                .build();

        DataStreamSource<String> dataStreamSource = env.addSource(sqlServerSource, "_transaction_log_source1");
        dataStreamSource.print("原始CDC数据 ==> ");

        // ==================== 新增：P0/P1分级处理流程 ====================

        // 1. 解析JSON字符串为JSONObject
        SingleOutputStreamOperator<JSONObject> parsedStream = dataStreamSource
                .map(new MapFunction<String, JSONObject>() {
                    @Override
                    public JSONObject map(String value) throws Exception {
                        try {
                            return JSON.parseObject(value);
                        } catch (Exception e) {
                            System.err.println("JSON解析失败: " + value);
                            return null;
                        }
                    }
                })
                .filter(obj -> obj != null); // 过滤掉解析失败的数据

        // 2. 使用处理器进行P0/P1分级处理
        SingleOutputStreamOperator<JSONObject> processedStream = parsedStream
                .process(new CDCDataProcessFunction());

        // 3. 获取主流（处理成功的数据）
        processedStream.print("P0/P1分级处理结果 ==> ");

        // 4. 获取侧输出流（异常数据）
        DataStream<JSONObject> errorStream = processedStream.getSideOutput(ERROR_TAG);
        DataStream<JSONObject> invalidDataStream = processedStream.getSideOutput(INVALID_DATA_TAG);

        errorStream.print("错误数据流 ==> ");
        invalidDataStream.print("无效数据流 ==> ");

        // 5. 可以继续将处理后的数据发送到Kafka或其他下游系统
        processedStream.map(JSON::toJSONString)
                .print("最终输出JSON字符串 ==> ");

        env.execute("SqlServer Comment Info CDC Job With P0/P1 Processing");
    }
}