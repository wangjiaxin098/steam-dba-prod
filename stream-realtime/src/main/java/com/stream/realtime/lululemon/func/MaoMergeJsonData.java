package com.stream.realtime.lululemon.func;

import com.alibaba.fastjson2.JSONObject;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MaoMergeJsonData extends RichMapFunction<JSONObject, JSONObject> {

    private static final Logger LOG = LoggerFactory.getLogger(MaoMergeJsonData.class);

    @Override
    public JSONObject map(JSONObject data) {

            if (data != null && data.containsKey("after") && data.getJSONObject("after") != null) {
                JSONObject after = data.getJSONObject("after");
                JSONObject source = data.getJSONObject("source");

                // 正确的获取数据库名方式
                String db = source.getString("db");  // 改为getString
                String schema = source.getString("schema");
                String table = source.getString("table");
                String op = data.getString("op");

                String tableName = db + "." + schema + "." + table;

                after.put("table_name", tableName);
                after.put("op", op);

                return after;
            }

  return null;

    }
}