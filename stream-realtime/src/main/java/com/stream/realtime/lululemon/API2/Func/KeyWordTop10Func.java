package com.stream.realtime.lululemon.API2.Func;

import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;

public class KeyWordTop10Func extends ProcessAllWindowFunction<JSONObject, JSONObject, TimeWindow>{


    @Override
    public void process(ProcessAllWindowFunction<JSONObject,
            JSONObject, TimeWindow>.Context context,
                        Iterable<JSONObject> iterable,
                        Collector<JSONObject> collector) throws Exception {

        HashMap<String, Integer> keywordCunt = new HashMap<>();

        for (JSONObject iter : iterable) {

            if ("search".equals(iter.getString("log_type"))){

                JSONArray keywords = iter.getJSONArray("keywords");


                if (keywords!=null){

                    for (int i = 0; i < keywords.size(); i++) {

                        String keyword = keywords.getString(i);

                        if (keyword!=null && !keyword.trim().isEmpty()){
                            keywordCunt.put(keyword, keywordCunt.getOrDefault(keyword, 0) + 1);
                        }

                    }


                }



            }

        }
        ArrayList<Map.Entry<String,Integer>> sortedEntries  = new ArrayList<>(keywordCunt.entrySet());

        sortedEntries.sort((a,b)->b.getValue().compareTo(a.getValue()));

        List<Map.Entry<String, Integer>> top10 = sortedEntries.subList(0, Math.min(10, sortedEntries.size()));

//        返回
        JSONObject result = new JSONObject();
        long end = context.window().getEnd();

        String dateStr = DateTimeFormatter.ofPattern("yyyyMMdd")
                .format(Instant.ofEpochMilli(end).atZone(ZoneId.of("Asia/Shanghai")));

        result.put("date", dateStr);

        // 添加Top10
        JSONArray top10Array = new JSONArray();
        for (int i = 0; i < top10.size(); i++) {

            Map.Entry<String, Integer> entry = top10.get(i);
            JSONObject keywordObj = new JSONObject();
            keywordObj.put("rank", i + 1);
            keywordObj.put("keyword", entry.getKey());
            keywordObj.put("count", entry.getValue());
            top10Array.add(keywordObj);

        }
        result.put("top10", top10Array);

        collector.collect(result);
    }


    }


