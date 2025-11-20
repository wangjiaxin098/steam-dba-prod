package com.stream.common;

import java.io.InputStream;
import java.util.Properties;

public class ConfigUtils {
    private static final Properties properties = new Properties();

    static {
        System.out.println("=== 开始加载配置文件 ===");
        loadConfig();
        System.out.println("=== 配置文件加载完成 ===");
        // 打印关键配置
        System.out.println("kafka.bootstrap.servers = " + getString("kafka.bootstrap.servers"));
    }

    private static void loadConfig() {
        try {
            // 明确指定配置文件路径
            String[] configPaths = {
                    "config.properties",
                    "/config.properties",
                    "conf/config.properties",
                    "src/main/resources/config.properties"
            };

            InputStream inputStream = null;
            for (String path : configPaths) {
                inputStream = ConfigUtils.class.getClassLoader().getResourceAsStream(path);
                if (inputStream != null) {
                    System.out.println("找到配置文件: " + path);
                    break;
                }
            }

            if (inputStream != null) {
                properties.load(inputStream);
                System.out.println("成功加载配置，包含 " + properties.size() + " 个配置项");
            } else {
                System.err.println("!!! 警告: 未找到任何配置文件，使用默认配置 !!!");
                setDefaultProperties();
            }
        } catch (Exception e) {
            System.err.println("!!! 错误: 加载配置文件失败: " + e.getMessage() + " !!!");
            setDefaultProperties();
        }
    }

    private static void setDefaultProperties() {
        // 设置默认配置
        properties.setProperty("kafka.bootstrap.servers", "localhost:9092");
        properties.setProperty("kafka.group.id", "flink-default-group");
        properties.setProperty("hbase.zookeeper.quorum", "localhost");
        properties.setProperty("hbase.zookeeper.port", "2181");
    }

    public static String getString(String key) {
        String value = properties.getProperty(key);
        if (value == null || value.trim().isEmpty() || value.contains("${")) {
            System.err.println("!!! 配置问题: key='" + key + "' 的值无效: " + value);
            // 返回安全的默认值
            switch (key) {
                case "kafka.bootstrap.servers":
                    return "localhost:9092";
                case "kafka.group.id":
                    return "flink-fallback-group";
                default:
                    return "";
            }
        }
        return value.trim();
    }

    // 测试方法
    public static void main(String[] args) {
        System.out.println("测试配置加载:");
        System.out.println("kafka.bootstrap.servers = " + getString("kafka.bootstrap.servers"));
        System.out.println("kafka.group.id = " + getString("kafka.group.id"));
    }


}