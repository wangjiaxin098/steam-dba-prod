package com.stream.common;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.hadoop.conf.Configuration;

import java.util.concurrent.TimeUnit;

/**
 * 环境参数设置工具类
 * time: 2025/10/25 className: EnvironmentSettingUtils.java
 *
 * @author zxx
 * @version 1.0.0
 */
public final class EnvironmentSettingUtils {

    private static final String HDFS_CHECKPOINT_PATH = ConfigUtils.getString("flink.checkpoint.hdfs.dir");
    // s3a://10.39.48.35:9000/flk-data
    private static final String MINIO_CHECKPOINT_PATH = ConfigUtils.getString("flink.checkpoint.minio.dir");

    /**
     * 默认参数设置 - 生产环境（包含HDFS依赖）
     *
     * @param env
     */
    public static void defaultParameter(StreamExecutionEnvironment env) {
        // 开启 checkpoint 支持在 STREAMING 模式下的 FlinkSink 操作
        env.enableCheckpointing(1000 * 30);
        // 设置状态后端
        env.setStateBackend(new HashMapStateBackend());
        CheckpointConfig config = env.getCheckpointConfig();

        // 设定语义模式，默认情况是 exactly_once
        config.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        // 设置 checkpoint 存储路径 - HDFS
        config.setCheckpointStorage(new FileSystemCheckpointStorage("hdfs://node101:8020/flink-point/ck"));
        // 设置 checkpoint 超时时间，默认为10分钟
        config.setCheckpointTimeout(10 * 60 * 1000);
        // 设定两个 checkpoint 之间的最小时间间隔
        config.setMinPauseBetweenCheckpoints(500);
        // 默认情况下，只有一个检查点可以运行
        config.setMaxConcurrentCheckpoints(1);
        // 外部检查点
        config.setExternalizedCheckpointCleanup(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        // 设置可以允许的 checkpoint 失败数
        config.setTolerableCheckpointFailureNumber(3);

        // 状态后端配置 - 使用本地文件系统
        String checkpointDir = "file:///tmp/flink-checkpoints";
        env.getCheckpointConfig().setCheckpointStorage(checkpointDir);

        //** 重启策略相关 */
        // 重启3次，每次失败后等待10000毫秒
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, 10000L));
        // 在5分钟内，只能重启5次，每次失败后最少需要等待10秒
        env.setRestartStrategy(RestartStrategies.failureRateRestart(5, Time.of(5, TimeUnit.MINUTES), Time.of(10, TimeUnit.SECONDS)));
    }

    /**
     * 本地开发环境参数设置 - 无HDFS依赖
     *
     * @param env
     */
    public static void defaultParameterLocal(StreamExecutionEnvironment env) {
        // 开启 checkpoint
        env.enableCheckpointing(30000); // 30秒

        // 设置状态后端
        env.setStateBackend(new HashMapStateBackend());
        CheckpointConfig config = env.getCheckpointConfig();

        // 设定语义模式
        config.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);

        // 使用本地文件系统作为检查点存储
        String localCheckpointPath = "file:///tmp/flink-checkpoints";
        config.setCheckpointStorage(new FileSystemCheckpointStorage(localCheckpointPath));

        // 设置 checkpoint 超时时间
        config.setCheckpointTimeout(5 * 60 * 1000); // 5分钟

        // 设定两个 checkpoint 之间的最小时间间隔
        config.setMinPauseBetweenCheckpoints(500);

        // 并发检查点数量
        config.setMaxConcurrentCheckpoints(1);

        // 外部检查点配置
        config.setExternalizedCheckpointCleanup(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        // 允许的 checkpoint 失败数
        config.setTolerableCheckpointFailureNumber(2);

        // 性能优化配置 - 移除不兼容的方法调用
        // env.getConfig().setLatencyTrackingInterval(5000); // 这个在 Flink 1.17 中可能不可用

        // 重启策略 - 简化版本
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, 10000L));

        // 其他本地模式优化
        env.setParallelism(1); // 本地开发建议设置为1
    }

    /**
     * 极简本地模式 - 用于快速测试
     *
     * @param env
     */
    public static void minimalLocalSetup(StreamExecutionEnvironment env) {
        // 对于 Flink 1.17，不能直接禁用检查点，可以设置很长的间隔来模拟
        env.enableCheckpointing(Long.MAX_VALUE); // 近似禁用检查点

        // 简化重启策略
        env.setRestartStrategy(RestartStrategies.noRestart());

        // 设置并行度
        env.setParallelism(1);

        // 移除不兼容的方法调用
        // env.getConfig().disableSysoutLogging(); // 这个方法在 Flink 1.17 中已移除
    }

    /**
     * 兼容性本地设置 - 推荐使用这个
     *
     * @param env
     */
    public static void compatibleLocalSetup(StreamExecutionEnvironment env) {
        // 基本配置
        env.setParallelism(1);

        // 检查点配置 - 使用本地文件系统
        env.enableCheckpointing(60000); // 60秒
        env.getCheckpointConfig().setCheckpointStorage("file:///tmp/flink-checkpoints");
        env.getCheckpointConfig().setCheckpointTimeout(300000); // 5分钟
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(500);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);

        // 重启策略
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(2, 5000L));

        // 状态后端
        env.setStateBackend(new HashMapStateBackend());
    }

    public static Configuration getMinioConfiguration() {
        Configuration configuration = new Configuration();
        configuration.set("fs.s3a.access.key", "NbX7zbq05FI0pvuRMFUy");
        configuration.set("fs.s3a.secret.key", "MX6yFEaajlsyPAnG6BUZB6FAGReLnJGCc8qAUZ5U");
        return configuration;
    }
}