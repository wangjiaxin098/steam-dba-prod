package com.stream.realtime.lululemon.API.func;

import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

public class WindowConfig {

    // 北京时区偏移 (UTC+8) - 16小时偏移对齐到北京时间自然日
    public static final Time BEIJING_OFFSET = Time.hours(16);

    // 每日窗口 - 对齐到北京时间自然日 (00:00-23:59)
    public static TumblingEventTimeWindows dailyWindow() {
        return TumblingEventTimeWindows.of(Time.days(1), BEIJING_OFFSET);
    }

    // 获取窗口对齐说明
    public static String getWindowInfo() {
        return "每日窗口: 00:00-23:59 (北京时间), 对齐偏移: " + BEIJING_OFFSET;
    }
}