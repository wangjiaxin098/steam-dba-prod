package com.stream.realtime.lululemon.API2.Func;

import com.alibaba.fastjson2.JSONObject;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;

/**
 * 区域访问统计窗口函数 - 适配Doris表结构
 */
public class RegionVisitCountAggregate extends ProcessWindowFunction<Tuple2<String, JSONObject>, JSONObject, String, TimeWindow> {

    @Override
    public void process(String province, Context context, Iterable<Tuple2<String, JSONObject>> elements, 
                       Collector<JSONObject> out) throws Exception {
        
        // 用于统计每个城市+运营商的访问次数
        Map<String, Long> cityIspCounts = new HashMap<>();
        long totalCount = 0L;
        
        for (Tuple2<String, JSONObject> element : elements) {
            // 直接从已经解析好的JSON对象中获取位置信息，不要重新解析！
            JSONObject jsonObj = element.f1;
            
            // 获取完整地址信息 - 直接从数据流中获取，不要重新调用IPLocationUtils
            String fullLocation = jsonObj.getString("full_location");
            if (fullLocation == null) {
                // 如果数据流中没有full_location字段，才使用IPLocationUtils（这种情况不应该发生）
                fullLocation = com.stream.realtime.lululemon.API2.utis.IPLocationUtils.extractFullLocation(jsonObj);
                System.err.println("警告: 数据流中缺少full_location字段，重新解析IP: " + jsonObj.getJSONObject("gis").getString("ip"));
            }
            
            String[] parts = fullLocation.split(" ");
            if (parts.length >= 4) {
                String country = parts[0];
                String provinceName = parts[1];
                String cityName = parts[2];
                String ispType = parts[3];
                
                // 跳过运营商为"未知"的数据
                if ("未知".equals(ispType)) {
                    continue;
                }
                
                // 创建城市+运营商的唯一键
                String cityIspKey = cityName + "|" + ispType;
                cityIspCounts.put(cityIspKey, cityIspCounts.getOrDefault(cityIspKey, 0L) + 1);
                totalCount++;
            }
        }
        
        // 如果过滤后没有数据，就不输出
        if (totalCount == 0) {
            return;
        }
        
        long windowEnd = context.window().getEnd();
        String dateStr = DateTimeFormatter.ofPattern("yyyyMMdd")
                .format(Instant.ofEpochMilli(windowEnd).atZone(ZoneId.of("Asia/Shanghai")));
        
        // 为每个城市+运营商组合输出一条记录
        for (Map.Entry<String, Long> entry : cityIspCounts.entrySet()) {
            String[] cityIspParts = entry.getKey().split("\\|");
            String cityName = cityIspParts[0];
            String ispType = cityIspParts[1];
            Long visitCount = entry.getValue();
            
            JSONObject result = new JSONObject();
            result.put("stat_date", dateStr);           // 统计日期
            result.put("province_name", province);      // 省份名称
            result.put("city_name", cityName);          // 城市名称
            result.put("isp_type", ispType);            // 运营商类型
            result.put("total_visits", visitCount);     // 总访问次数
            result.put("update_time", new Timestamp(System.currentTimeMillis())); // 更新时间
            
            out.collect(result);
        }
        
        System.out.println("区域统计输出: 日期=" + dateStr + ", 省份=" + province + ", 总记录数=" + cityIspCounts.size());
    }
}