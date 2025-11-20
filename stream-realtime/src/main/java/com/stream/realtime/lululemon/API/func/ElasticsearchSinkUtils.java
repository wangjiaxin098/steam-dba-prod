// ElasticsearchSinkUtils.java
package com.stream.realtime.lululemon.API.func;

import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.streaming.connectors.elasticsearch.ElasticsearchSinkFunction;
import org.apache.flink.streaming.connectors.elasticsearch.RequestIndexer;
import org.apache.flink.streaming.connectors.elasticsearch7.ElasticsearchSink;
import org.apache.http.HttpHost;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.client.Requests;
// 修改这行导入
import org.elasticsearch.common.xcontent.XContentType;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

public class ElasticsearchSinkUtils {

    /**
     * 获取ES主机列表
     */
    private static List<HttpHost> getHttpHosts() {
        List<HttpHost> httpHosts = new ArrayList<>();
        httpHosts.add(new HttpHost("172.24.56.116", 9200, "http"));
        return httpHosts;
    }

    /**
     * 创建用户画像ES Sink
     */
    public static ElasticsearchSink<String> createUserProfileSink() {
        List<HttpHost> httpHosts = getHttpHosts();

        ElasticsearchSink.Builder<String> esSinkBuilder = new ElasticsearchSink.Builder<>(
                httpHosts,
                new ElasticsearchSinkFunction<String>() {
                    @Override
                    public void process(String element, RuntimeContext ctx, RequestIndexer indexer) {
                        try {
                            // 解析JSON字符串
                            JsonObject json = JsonParser.parseString(element).getAsJsonObject();

                            // 创建索引请求
                            IndexRequest indexRequest = Requests.indexRequest()
                                    .index("user_behavior_profile")
                                    .id(generateId(json))
                                    .source(element, XContentType.JSON);

                            indexer.add(indexRequest);

                            // 打印写入日志（可选）
                            System.out.println("✅ ES写入成功 - 用户ID: " +
                                    (json.has("user_id") ? json.get("user_id").getAsString() : "unknown"));

                        } catch (Exception e) {
                            System.err.println("❌ ES Sink处理失败: " + e.getMessage());
                            System.err.println("失败数据: " + element);
                            e.printStackTrace();
                        }
                    }

                    private String generateId(JsonObject json) {
                        // 使用user_id + 时间戳作为ID
                        String userId = json.has("user_id") ? json.get("user_id").getAsString() : "unknown";
                        String timestamp = json.has("update_time") ?
                                json.get("update_time").getAsString() :
                                String.valueOf(System.currentTimeMillis());
                        return userId + "_" + timestamp.hashCode();
                    }
                }
        );

        // 配置批量参数 - 优化配置
        esSinkBuilder.setBulkFlushMaxActions(50);    // 降低批量大小
        esSinkBuilder.setBulkFlushInterval(10000);   // 增加刷新间隔
        esSinkBuilder.setBulkFlushBackoff(true);     // 启用退避策略

        // 添加重试配置
        esSinkBuilder.setBulkFlushBackoffType(ElasticsearchSink.FlushBackoffType.EXPONENTIAL);
        esSinkBuilder.setBulkFlushBackoffDelay(1000L);  // 初始延迟1秒
        esSinkBuilder.setBulkFlushBackoffRetries(3);    // 重试3次

        return esSinkBuilder.build();
    }

    /**
     * 创建页面访问统计ES Sink
     */
    public static ElasticsearchSink<String> createPageViewSink() {
        List<HttpHost> httpHosts = getHttpHosts();

        ElasticsearchSink.Builder<String> esSinkBuilder = new ElasticsearchSink.Builder<>(
                httpHosts,
                new ElasticsearchSinkFunction<String>() {
                    @Override
                    public void process(String element, RuntimeContext ctx, RequestIndexer indexer) {
                        try {
                            JsonObject json = JsonParser.parseString(element).getAsJsonObject();

                            IndexRequest indexRequest = Requests.indexRequest()
                                    .index("page_view_stats")
                                    .id(UUID.randomUUID().toString())
                                    .source(element, XContentType.JSON);

                            indexer.add(indexRequest);

                        } catch (Exception e) {
                            System.err.println("页面统计ES Sink失败: " + e.getMessage());
                            e.printStackTrace();
                        }
                    }
                }
        );

        esSinkBuilder.setBulkFlushMaxActions(50);
        esSinkBuilder.setBulkFlushInterval(3000);

        return esSinkBuilder.build();
    }

    /**
     * 创建搜索词统计ES Sink
     */
    public static ElasticsearchSink<String> createKeywordSink() {
        List<HttpHost> httpHosts = getHttpHosts();

        ElasticsearchSink.Builder<String> esSinkBuilder = new ElasticsearchSink.Builder<>(
                httpHosts,
                new ElasticsearchSinkFunction<String>() {
                    @Override
                    public void process(String element, RuntimeContext ctx, RequestIndexer indexer) {
                        try {
                            JsonObject json = JsonParser.parseString(element).getAsJsonObject();

                            IndexRequest indexRequest = Requests.indexRequest()
                                    .index("keyword_stats")
                                    .id(UUID.randomUUID().toString())
                                    .source(element, XContentType.JSON);

                            indexer.add(indexRequest);

                        } catch (Exception e) {
                            System.err.println("搜索词ES Sink失败: " + e.getMessage());
                            e.printStackTrace();
                        }
                    }
                }
        );

        esSinkBuilder.setBulkFlushMaxActions(50);
        esSinkBuilder.setBulkFlushInterval(3000);

        return esSinkBuilder.build();
    }
}