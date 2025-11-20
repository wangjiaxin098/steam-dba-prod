package com.stream.realtime.flink.func;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.stream.common.DateTimeUtils;
import org.apache.flink.api.common.functions.MapFunction;


public class MapConvertLogOriginAndGetDsTimeFunc implements MapFunction<String, JsonObject> {
    @Override
    public JsonObject map(String value) throws Exception {
        JsonObject valueJson = JsonParser.parseString(value).getAsJsonObject();
        long ts = valueJson.get("ts").getAsLong();
        String userId = valueJson.get("user_id").getAsString();
        String ds = DateTimeUtils.tsToDate(ts);
        valueJson.addProperty("ds",ds);
        valueJson.addProperty("key_column",userId+"_"+ds);
        return valueJson;
    }
}
