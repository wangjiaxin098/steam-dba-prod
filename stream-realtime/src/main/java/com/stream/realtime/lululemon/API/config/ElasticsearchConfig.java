// ElasticsearchConfig.java
package com.stream.realtime.lululemon.API.config;

import org.apache.http.HttpHost;
import org.elasticsearch.client.RestHighLevelClient;

public class ElasticsearchConfig {

    private static final String ES_HOST = "localhost";
    private static final int ES_PORT = 9200;
    private static final String ES_SCHEME = "http";

    public static HttpHost[] getHttpHosts() {
        return new HttpHost[]{
                new HttpHost(ES_HOST, ES_PORT, ES_SCHEME)
        };
    }

    public static String getEsUrl() {
        return ES_SCHEME + "://" + ES_HOST + ":" + ES_PORT;
    }
}