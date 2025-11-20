package com.stream.realtime.lululemon.API2.Func;

import com.alibaba.fastjson2.JSONObject;
import com.stream.realtime.lululemon.API2.utis.IPLocationUtils;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

public class RegionHeatMapProcessor {

    /**
     * 处理区域热力统计 - 过滤掉国外和解析失败的数据
     */
    public static SingleOutputStreamOperator<JSONObject> processRegionHeatMap(
            SingleOutputStreamOperator<JSONObject> dataStream) {

        System.out.println("=== 开始区域热力统计处理 ===");

        // 0. 先添加完整的位置信息到数据流中
        SingleOutputStreamOperator<JSONObject> dataWithLocation = dataStream
                .map(value -> {
                    // 解析IP位置信息并添加到JSON中
                    String fullLocation = IPLocationUtils.extractFullLocation(value);
                    value.put("full_location", fullLocation);
                    return value;
                })
                .uid("addFullLocation")
                .name("addFullLocation");

        // 1. 过滤逻辑 - 只保留中国且解析成功的数据
        SingleOutputStreamOperator<JSONObject> filteredData = dataWithLocation
                .filter(new FilterFunction<JSONObject>() {
                    @Override
                    public boolean filter(JSONObject value) throws Exception {
                        String fullLocation = value.getString("full_location");
                        System.out.println("IP解析结果: " + fullLocation);
                        
                        String[] parts = fullLocation.split(" ");
                        if (parts.length >= 4) {
                            String country = parts[0];
                            String province = parts[1];
                            String city = parts[2];
                            String isp = parts[3];
                            
                            // 检查是否为中国且不是未知数据
                            boolean isChina = "中国".equals(country);
                            boolean isNotUnknown = !"未知".equals(province) && 
                                                  !"未知".equals(city) && 
                                                  !"未知".equals(isp) &&
                                                  !"内网".equals(province);
                            
                            boolean keep = isChina && isNotUnknown;
                            System.out.println("过滤检查 - 国家:" + country + 
                                             ", 省份:" + province + 
                                             ", 城市:" + city + 
                                             ", 运营商:" + isp + 
                                             ", 保留:" + keep);
                            return keep;
                        }
                        System.out.println("过滤检查 - IP解析格式错误，过滤掉");
                        return false;
                    }
                })
                .uid("filterValidChinaData")
                .name("filterValidChinaData");

        // 2. 提取省份信息
        SingleOutputStreamOperator<Tuple2<String, JSONObject>> provinceData = filteredData
                .map(new MapFunction<JSONObject, Tuple2<String, JSONObject>>() {
                    @Override
                    public Tuple2<String, JSONObject> map(JSONObject value) throws Exception {
                        // 直接从已经解析好的full_location中提取省份
                        String fullLocation = value.getString("full_location");
                        String[] parts = fullLocation.split(" ");
                        String province = parts.length >= 2 ? parts[1] : "未知";
                        System.out.println("省份提取成功 - 省份: " + province);
                        return Tuple2.of(province, value);
                    }
                })
                .uid("extractProvince")
                .name("extractProvince");

        // 3. 按省份和天窗口进行统计
        SingleOutputStreamOperator<JSONObject> regionHeatMap = provinceData
                .keyBy(tuple -> tuple.f0) // 按省份分组
                .window(TumblingEventTimeWindows.of(Time.days(1)))
                .process(new RegionVisitCountAggregate())  // 使用修复后的类
                .uid("regionHeatMap")
                .name("regionHeatMap");

        return regionHeatMap;
    }
}