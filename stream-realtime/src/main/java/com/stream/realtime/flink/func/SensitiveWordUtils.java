package com.stream.realtime.flink.func;

import com.github.houbb.sensitive.word.bs.SensitiveWordBs;

import java.util.*;
import java.util.stream.Collectors;

public class SensitiveWordUtils {

    private static final SensitiveWordBs BS = SensitiveWordBs.newInstance().init();

    /**
     * 返回最终敏感词列表：优先完整词，并做“最长匹配”去重
     */
    public static List<String> detect(String text) {
        if (text == null || text.isEmpty()) {
            return Collections.emptyList();
        }

        // 1. DFA 返回的原始命中（可能是短词）
        List<String> dfaList = BS.findAll(text);

        // 2. 自定义词典里的完整词（从 sensitiveword_ext.dic 读取）
        Set<String> fullWords = SensitiveDictLoader.getFullWordSet();

        // 3. 在原文本中查找所有“完整词”
        List<String> fullMatches = fullWords.stream()
                .filter(text::contains)
                .collect(Collectors.toList());

        // 4. 先合并成候选集合（保持插入顺序去重）
        LinkedHashSet<String> candidate = new LinkedHashSet<>();
        candidate.addAll(fullMatches);
        candidate.addAll(dfaList);

        // 5. 按长度从大到小排序，做“最长优先”去重：
        //    如果一个词已经被更长的词包含，就不再保留
        List<String> sorted = new ArrayList<>(candidate);
        sorted.sort((a, b) -> Integer.compare(b.length(), a.length())); // 长的在前

        List<String> result = new ArrayList<>();
        for (String w : sorted) {
            boolean isSub = false;
            for (String kept : result) {
                if (kept.contains(w)) {
                    isSub = true;
                    break;
                }
            }
            if (!isSub) {
                result.add(w);
            }
        }

        // 6. 如果你希望按文本中出现的顺序再排一下，也可以：
        result.sort(Comparator.comparingInt(text::indexOf));

        return result;
    }

    public static class AnalyzeService {
        public static class AnalyzeResult {
            public final List<String> tokens;
            public final List<String> sensitiveWords;

            public AnalyzeResult(List<String> tokens, List<String> sensitiveWords) {
                this.tokens = tokens;
                this.sensitiveWords = sensitiveWords;
            }

            @Override
            public String toString() {
                return "tokens=" + tokens + ", sensitiveWords=" + sensitiveWords;
            }
        }

        // ======================= 原有方法保持不变 ==========================
        public static AnalyzeResult analyze(String text) {
            List<String> tokens = IKAnalyzerUtils.split(text);
            List<String> sensitiveWords = detect(text);
            return new AnalyzeResult(tokens, sensitiveWords);
        }

        // ======================= 新增：返回 P0 的方法 ========================
        public static AnalyzeResult analyzeP0(String text) {
            List<String> tokens = IKAnalyzerUtils.split(text);
            List<String> all = detect(text);

            // P0：来自 sensitiveword_ext.dic
            Set<String> p0Set = SensitiveDictLoader.getFullWordSet();
            List<String> p0 = all.stream()
                    .filter(p0Set::contains)
                    .collect(Collectors.toList());

            return new AnalyzeResult(tokens, p0);
        }

        // ======================= 新增：返回 P1 的方法 ========================
        public static AnalyzeResult analyzeP1(String text) {
            List<String> tokens = IKAnalyzerUtils.split(text);
            List<String> all = detect(text);

            // P0 词典
            Set<String> p0Set = SensitiveDictLoader.getFullWordSet();

            // P1：不在 sensitiveword_ext.dic 中的命中
            List<String> p1 = all.stream()
                    .filter(w -> !p0Set.contains(w))
                    .collect(Collectors.toList());

            return new AnalyzeResult(tokens, p1);
        }

    }
}
