package com.stream.realtime.flink;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.ververica.cdc.connectors.postgres.PostgreSQLSource;
import com.ververica.cdc.debezium.DebeziumSourceFunction;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import lombok.SneakyThrows;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;

import java.util.Properties;
import java.util.UUID;

public class PostgresUserProfilefoCDC {

    @SneakyThrows
    public static void main(String[] args) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 检查点配置
        env.enableCheckpointing(60000); // 60秒间隔
        env.getCheckpointConfig().setCheckpointStorage("file:///D:/Flink_HDFS");
        env.setParallelism(1);

        // PostgreSQL CDC 配置 - 使用唯一的复制槽名称
        Properties debeziumProperties = new Properties();
        debeziumProperties.put("snapshot.mode", "initial");
        debeziumProperties.put("snapshot.fetch.size", "200");
        debeziumProperties.put("slot.name", "flink_pg_cdc_slot_" + UUID.randomUUID().toString().substring(0, 8));
        debeziumProperties.put("decimal.handling.mode", "double");
        debeziumProperties.put("plugin.name", "pgoutput");

        // 添加自动清理配置
        debeziumProperties.put("slot.drop.on.stop", "true");
        debeziumProperties.put("publication.autocreate.mode", "filtered");

        // 连接超时和重试配置
        debeziumProperties.put("connect.timeout.ms", "10000");
        debeziumProperties.put("connect.backoff.max.delay.ms", "10000");
        debeziumProperties.put("max.batch.size", "1024");
        debeziumProperties.put("max.queue.size", "2048");

        // 创建 PostgreSQL CDC Source
        DebeziumSourceFunction<String> postgresSource = PostgreSQLSource.<String>builder()
                .hostname("localhost")
                .port(5432)
                .database("spider_db")
                .schemaList("public")
                .tableList("public.user_profiles")
                .username("postgres")
                .password("Wangjiaxin0325")
                .decodingPluginName("pgoutput")
                .debeziumProperties(debeziumProperties)
                .deserializer(new JsonDebeziumDeserializationSchema())
                .build();

        DataStreamSource<String> dataStreamSource = env.addSource(postgresSource, "_postgres_cdc_source");

        SingleOutputStreamOperator<JSONObject> converStr2JsonDS = dataStreamSource.map(JSON::parseObject)
                .uid("converStr2JsonDS")
                .name("converStr2JsonDS");

        // 打印结果到控制台
        converStr2JsonDS.print("PostgreSQL CDC -> ");

        // 写入HBase
        converStr2JsonDS.addSink(new HBaseSink())
                .uid("hbase_sink")
                .name("hbase_sink");

        env.execute("PostgreSQL CDC to HBase");
    }

    // HBase Sink 实现
    public static class HBaseSink extends RichSinkFunction<JSONObject> {
        private Connection connection;
        private Table table;

        @Override
        public void open(Configuration parameters) throws Exception {
            super.open(parameters);

            // HBase 配置
            org.apache.hadoop.conf.Configuration config = HBaseConfiguration.create();
            config.set("hbase.zookeeper.quorum", "localhost");
            config.set("hbase.zookeeper.property.clientPort", "2181");
            config.set("zookeeper.znode.parent", "/hbase");

            // 连接超时配置
            config.set("hbase.client.operation.timeout", "30000");
            config.set("hbase.client.scanner.timeout.period", "30000");
            config.set("hbase.rpc.timeout", "30000");

            // 创建HBase连接
            connection = ConnectionFactory.createConnection(config);

            // 检查表是否存在，如果不存在则创建
            Admin admin = connection.getAdmin();
            TableName tableName = TableName.valueOf("user_profiles");
            if (!admin.tableExists(tableName)) {
                // 创建表
                TableDescriptorBuilder tableBuilder = TableDescriptorBuilder.newBuilder(tableName);
                ColumnFamilyDescriptorBuilder columnFamilyBuilder =
                        ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes("info"));
                tableBuilder.setColumnFamily(columnFamilyBuilder.build());
                admin.createTable(tableBuilder.build());
                System.out.println("Created HBase table: user_profiles");
            }
            admin.close();

            table = connection.getTable(tableName);
        }

        @Override
        public void invoke(JSONObject value, Context context) throws Exception {
            try {
                // 解析CDC数据
                String operation = value.getString("op");
                JSONObject after = value.getJSONObject("after");
                JSONObject before = value.getJSONObject("before");

                System.out.println("Processing operation: " + operation);

                // 根据操作类型处理数据
                switch (operation) {
                    case "c": // insert
                    case "r": // read (snapshot)
                        if (after != null) {
                            insertOrUpdateData(after);
                        }
                        break;
                    case "u": // update
                        if (after != null) {
                            insertOrUpdateData(after);
                        }
                        break;
                    case "d": // delete
                        if (before != null) {
                            deleteData(before);
                        }
                        break;
                    default:
                        System.out.println("Unknown operation: " + operation);
                }

            } catch (Exception e) {
                System.err.println("Error processing CDC data: " + e.getMessage());
                e.printStackTrace();
            }
        }

        private void insertOrUpdateData(JSONObject data) throws Exception {
            // 关键修改：使用 user_id 作为RowKey
            String rowKey = data.getString("user_id");
            if (rowKey == null) {
                System.out.println("No row key found in data: " + data.toJSONString());
                return;
            }

            Put put = new Put(Bytes.toBytes(rowKey));

            // 添加所有字段到HBase
            for (String key : data.keySet()) {
                if (!"user_id".equals(key)) { // user_id作为rowkey，不重复存储
                    Object value = data.get(key);
                    if (value != null) {
                        put.addColumn(
                                Bytes.toBytes("info"), // 列族
                                Bytes.toBytes(key),   // 列名
                                Bytes.toBytes(value.toString()) // 值
                        );
                    }
                }
            }

            table.put(put);
            System.out.println("Inserted/Updated row: " + rowKey);
        }

        private void deleteData(JSONObject data) throws Exception {
            // 关键修改：使用 user_id 作为RowKey
            String rowKey = data.getString("user_id");
            if (rowKey != null) {
                Delete delete = new Delete(Bytes.toBytes(rowKey));
                table.delete(delete);
                System.out.println("Deleted row: " + rowKey);
            }
        }

        @Override
        public void close() throws Exception {
            if (table != null) {
                table.close();
            }
            if (connection != null) {
                connection.close();
            }
            super.close();
        }
    }
}