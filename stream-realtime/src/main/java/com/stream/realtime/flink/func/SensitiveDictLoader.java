package com.stream.realtime.flink.func;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;

public class SensitiveDictLoader {
    private static final Set<String> FULL_WORD_SET = new HashSet<>();

    static {
        try {
            InputStream is = SensitiveDictLoader.class
                    .getClassLoader()
                    .getResourceAsStream("ik/suspected-sensitive-words.txt");

            if (is == null) {
                System.err.println("[SensitiveDictLoader] cannot find resource: suspected-sensitive-words.txt");
            }

            if (is != null) {
                try (BufferedReader reader = new BufferedReader(
                        new InputStreamReader(is, StandardCharsets.UTF_8))) {

                    String line;
                    while ((line = reader.readLine()) != null) {
                        line = line.trim();
                        if (!line.isEmpty()) {
                            FULL_WORD_SET.add(line);
                        }
                    }
                }
            }

            System.err.println("[SensitiveDictLoader] loaded words: " + FULL_WORD_SET.size());
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    public static Set<String> getFullWordSet() {
        return FULL_WORD_SET;
    }
}
