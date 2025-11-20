package com.stream.realtime.flink.func;

import com.alibaba.fastjson2.JSONObject;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * CDC数据处理函数，负责P0/P1分级处理
 */
public class CDCDataProcessFunction extends ProcessFunction<JSONObject, JSONObject> {

    // 在本地重新定义 OutputTag
    private static final OutputTag<JSONObject> ERROR_TAG = new OutputTag<JSONObject>("error-stream"){};
    private static final OutputTag<JSONObject> INVALID_DATA_TAG = new OutputTag<JSONObject>("invalid-data-stream"){};

    @Override
    public void processElement(JSONObject cdcData, Context ctx, Collector<JSONObject> out) throws Exception {
        try {
            // 检查数据是否包含必要的结构
            JSONObject dataToProcess = cdcData;

            // 如果是CDC格式，提取after数据
            if (cdcData.containsKey("after")) {
                dataToProcess = cdcData.getJSONObject("after");
                // 保留CDC操作信息
                dataToProcess.put("cdc_operation", cdcData.getString("op"));
                dataToProcess.put("cdc_timestamp", cdcData.getLong("ts_ms"));
            }

            // 检查必要字段
            if (dataToProcess.getString("user_id") == null || dataToProcess.getString("order_id") == null) {
                JSONObject errorInfo = new JSONObject();
                errorInfo.put("original_data", dataToProcess);
                errorInfo.put("error_reason", "Missing required fields: user_id or order_id");
                errorInfo.put("error_timestamp", System.currentTimeMillis());
                ctx.output(INVALID_DATA_TAG, errorInfo);
                return;
            }

            // 使用处理器进行P0/P1分级处理
            JSONObject processedData = SqlServerCDCProcessor.process(dataToProcess);

            // 输出处理后的数据
            out.collect(processedData);

        } catch (Exception e) {
            JSONObject errorData = new JSONObject();
            errorData.put("original_data", cdcData);
            errorData.put("error_message", e.getMessage());
            errorData.put("error_timestamp", System.currentTimeMillis());
            errorData.put("error_type", "process_exception");
            ctx.output(ERROR_TAG, errorData);
        }
    }

    // 提供获取 OutputTag 的方法，供主类使用
    public static OutputTag<JSONObject> getErrorTag() {
        return ERROR_TAG;
    }

    public static OutputTag<JSONObject> getInvalidDataTag() {
        return INVALID_DATA_TAG;
    }
}