package com.stream.realtime.flink.func;

import com.alibaba.fastjson2.JSONObject;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.apache.hadoop.hbase.*;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;

import java.io.IOException;

/**
 * HBase用户信息查询函数 - FastJSON版本
 */
public class HBaseUserLookupFunction extends RichFlatMapFunction<JSONObject, JSONObject> {

    private transient Connection connection;
    private transient Table table;

    private final String tableName = "user_profiles";
    private final String columnFamily = "info";

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        org.apache.hadoop.conf.Configuration hbaseConfig = HBaseConfiguration.create();
        hbaseConfig.set("hbase.zookeeper.quorum", "localhost");
        hbaseConfig.set("hbase.zookeeper.property.clientPort", "2181");
        hbaseConfig.set("zookeeper.znode.parent", "/hbase");

        hbaseConfig.set("hbase.client.operation.timeout", "30000");
        hbaseConfig.set("hbase.client.scanner.timeout.period", "30000");
        hbaseConfig.set("hbase.rpc.timeout", "30000");

        try {
            connection = ConnectionFactory.createConnection(hbaseConfig);
            table = connection.getTable(TableName.valueOf(tableName));
            System.out.println("HBase connection established successfully");
        } catch (IOException e) {
            System.err.println("Failed to connect to HBase: " + e.getMessage());
            throw new RuntimeException("HBase connection failed", e);
        }
    }

    @Override
    public void flatMap(JSONObject behavior, Collector<JSONObject> out) throws Exception {
        String userId = behavior.getString("user_id");

        if (userId == null || userId.trim().isEmpty()) {
            System.out.println("Missing user_id in behavior data: " + behavior.toJSONString());
            behavior.put("user_base_info", new JSONObject());
            out.collect(behavior);
            return;
        }

        try {
            Get get = new Get(Bytes.toBytes(userId));
            Result result = table.get(get);

            JSONObject userInfo = new JSONObject();

            if (!result.isEmpty()) {
                for (Cell cell : result.rawCells()) {
                    String qualifier = Bytes.toString(cell.getQualifierArray(),
                            cell.getQualifierOffset(), cell.getQualifierLength());
                    String value = Bytes.toString(cell.getValueArray(),
                            cell.getValueOffset(), cell.getValueLength());

                    userInfo.put(qualifier, convertValue(qualifier, value));
                }
//                System.out.println("Found user info for user_id: " + userId);
            }

            behavior.put("user_base_info", userInfo);
            out.collect(behavior);

        } catch (IOException e) {
            System.err.println("Error querying HBase for user_id: " + userId);
            behavior.put("user_base_info", new JSONObject());
            out.collect(behavior);
        }
    }

    private Object convertValue(String qualifier, String value) {
        if (value == null) return null;

        try {
            switch (qualifier) {
                case "age":
                case "height":
                case "weight":
                    return Integer.parseInt(value);
                case "monthly_expense":
                case "credit_score":
                    return Double.parseDouble(value);
                case "is_vip":
                case "is_active":
                    return Boolean.parseBoolean(value);
                default:
                    return value;
            }
        } catch (NumberFormatException e) {
            System.err.println("Error converting value for " + qualifier + ": " + value);
            return value;
        }
    }

    @Override
    public void close() throws Exception {
        super.close();
        try {
            if (table != null) table.close();
            if (connection != null && !connection.isClosed()) connection.close();
        } catch (IOException e) {
            System.err.println("Error closing HBase resources: " + e.getMessage());
        }
    }
}