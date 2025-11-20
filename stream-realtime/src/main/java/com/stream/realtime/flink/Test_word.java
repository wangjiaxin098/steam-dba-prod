package com.stream.realtime.flink;

import com.stream.realtime.flink.func.SensitiveWordUtils;

public class Test_word {
    public static void main(String[] args) {
        String word="今天太阳真温暖";
        SensitiveWordUtils.AnalyzeService.AnalyzeResult p0 = SensitiveWordUtils.AnalyzeService.analyzeP0(word);
        SensitiveWordUtils.AnalyzeService.AnalyzeResult p1 = SensitiveWordUtils.AnalyzeService.analyzeP1(word);

        System.out.println("P0 命中：" + p0.sensitiveWords);
        System.out.println("P1 命中：" + p1.sensitiveWords);

    }
}
