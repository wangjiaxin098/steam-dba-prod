package com.stream.realtime.flink.func;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;

import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;

/**
 * Doris StreamLoad Sink
 */
public class DorisSink implements SinkFunction<String> {

    private static final String DORIS_FE_NODES = "172.24.56.116:8030";
    private static final String DORIS_DATABASE = "spider_db";
    private static final String DORIS_TABLE = "user_info_label";
    private static final String DORIS_USERNAME = "root";
    private static final String DORIS_PASSWORD = "123456";

    private final String streamLoadUrl;

    public DorisSink() {
        // 拼接 StreamLoad URL
        this.streamLoadUrl = String.format(
                "http://%s/api/%s/%s/_stream_load",
                DORIS_FE_NODES, DORIS_DATABASE, DORIS_TABLE
        );
    }

    @Override
    public void invoke(String value, Context context) throws Exception {
        HttpURLConnection conn = null;
        try {
            URL url = new URL(streamLoadUrl);
            conn = (HttpURLConnection) url.openConnection();
            conn.setRequestMethod("PUT");
            conn.setDoOutput(true);
            conn.setRequestProperty("Authorization", "Basic " + encodeBase64(DORIS_USERNAME + ":" + DORIS_PASSWORD));
            conn.setRequestProperty("label", "flink_load_" + System.currentTimeMillis());
            conn.setRequestProperty("format", "json");
            conn.setRequestProperty("column_separator", ",");

            try (OutputStream os = conn.getOutputStream()) {
                os.write((value + "\n").getBytes(StandardCharsets.UTF_8));
            }

            int code = conn.getResponseCode();
            if (code != 200) {
                throw new RuntimeException("Doris StreamLoad failed, HTTP code: " + code);
            }
        } finally {
            if (conn != null) {
                conn.disconnect();
            }
        }
    }

    private String encodeBase64(String str) {
        return java.util.Base64.getEncoder().encodeToString(str.getBytes(StandardCharsets.UTF_8));
    }

    // 工具方法：把 JSONObject 转成 Doris 可写格式
    public static String toDorisJson(JSONObject obj) {
        return obj.toJSONString();
    }
}
