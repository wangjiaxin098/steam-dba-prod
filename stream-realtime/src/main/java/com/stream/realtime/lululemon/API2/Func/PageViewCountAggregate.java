package com.stream.realtime.lululemon.API2.Func;

import com.alibaba.fastjson2.JSONObject;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

public class PageViewCountAggregate
        extends ProcessWindowFunction<JSONObject, Tuple3<String, String, Long>, String, TimeWindow> {

    @Override
    public void process(String key, Context context, Iterable<JSONObject> elements, Collector<Tuple3<String, String, Long>> out) throws Exception {
        long cnt = 0L;
        for (JSONObject e : elements) {
            cnt++;
        }

        long windowEnd = context.window().getEnd();
        String dateStr = DateTimeFormatter.ofPattern("yyyyMMdd")
                .format(Instant.ofEpochMilli(windowEnd).atZone(ZoneId.of("Asia/Shanghai")));

        // 输出格式：日期, log_type, 计数
        out.collect(Tuple3.of(dateStr, key, cnt));
    }
}