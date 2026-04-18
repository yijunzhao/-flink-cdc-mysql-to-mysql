package com.rongzer.flink.job;

import com.rongzer.flink.job.cli.PreviewCliOptions;
import com.rongzer.flink.job.config.SyncJobConfig;
import com.rongzer.flink.job.meta.MysqlSchemaLoader;
import com.rongzer.flink.job.plan.SyncPlan;
import com.rongzer.flink.job.plan.SyncPlanPreviewer;
import com.rongzer.flink.job.table.SyncTablePlanner;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig.ExternalizedCheckpointCleanup;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

/**
 * MySQL 到 MySQL 的 Flink CDC 实时同步作业入口。
 *
 * <p>经过多轮重构后，主类进一步收敛为“编排层”：
 * <p>1. 解析普通运行模式 / 计划预览子命令
 * <p>2. 加载同步配置
 * <p>3. 构建完整同步计划
 * <p>4. 在需要时输出同步计划
 * <p>5. 真正提交 Flink 作业
 *
 * <p>这样可以把复杂逻辑留给专门的 loader / planner / previewer，
 * 主类本身只保留清晰稳定的启动流程。
 */
public final class MysqlToMysqlCdcJob {

    private MysqlToMysqlCdcJob() {
    }

    public static void main(String[] args) throws Exception {
        PreviewCliOptions cliOptions = PreviewCliOptions.parse(args);
        if (cliOptions.previewCommand()) {
            runPreviewCommand(args, cliOptions);
            return;
        }
        runSyncJob(args);
    }

    /**
     * 普通作业模式：
     * <p>构建同步计划 -> 输出预览 -> 准备目标库表 -> 提交 Flink 作业。
     */
    private static void runSyncJob(String[] args) throws Exception {
        SyncJobConfig config = SyncJobConfig.load(args);
        MysqlSchemaLoader schemaLoader = new MysqlSchemaLoader();
        SyncPlan syncPlan = schemaLoader.loadSyncPlan(config);

        new SyncPlanPreviewer().output(config, syncPlan);
        if (config.isPreviewOnly()) {
            return;
        }

        schemaLoader.ensureTargetDatabase(config);
        if (config.isAutoCreateTables()) {
            schemaLoader.ensureTargetTables(config, syncPlan);
        }

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(config.getParallelism());
        configureCheckpointing(env, config);

        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);
        StatementSet statementSet = tableEnv.createStatementSet();
        SyncTablePlanner tablePlanner = new SyncTablePlanner();

        for (int index = 0; index < syncPlan.tables().size(); index++) {
            tablePlanner.registerAndAddInsert(tableEnv, statementSet, config, syncPlan.tables().get(index), index);
        }

        statementSet.execute();
    }

    /**
     * 计划预览模式：
     * <p>只构建同步计划并导出，不初始化 Flink 执行环境，不提交作业。
     *
     * <p>适合上线前做“离线核对”：
     * <p>- 源表 -> 目标表映射
     * <p>- 字段重命名
     * <p>- 字段转换/脱敏
     * <p>- 行过滤条件
     */
    private static void runPreviewCommand(String[] args, PreviewCliOptions cliOptions) throws Exception {
        SyncJobConfig baseConfig = SyncJobConfig.load(args);
        SyncJobConfig effectiveConfig = baseConfig.withPreview(cliOptions.merge(baseConfig.getPreview()));

        MysqlSchemaLoader schemaLoader = new MysqlSchemaLoader();
        SyncPlan syncPlan = schemaLoader.loadSyncPlan(effectiveConfig);
        new SyncPlanPreviewer().output(effectiveConfig, syncPlan);
    }

    /**
     * 应用 Flink Checkpoint 配置。
     *
     * <p>这里统一负责断点续传相关的运行时配置，保证：
     * <p>- 快照 + Binlog 增量同步过程具备恢复能力
     * <p>- 作业失败后可基于 checkpoint 状态继续消费
     * <p>- 与目标端 JDBC upsert 写入语义协同工作
     */
    private static void configureCheckpointing(StreamExecutionEnvironment env, SyncJobConfig config) {
        if (!config.isCheckpointEnabled()) {
            return;
        }

        env.enableCheckpointing(config.getCheckpointInterval().toMillis(), CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointTimeout(config.getCheckpointTimeout().toMillis());
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(config.getMinPauseBetweenCheckpoints().toMillis());
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(config.getMaxConcurrentCheckpoints());
        env.getCheckpointConfig()
                .setTolerableCheckpointFailureNumber(config.getTolerableCheckpointFailureNumber());
        env.getCheckpointConfig().enableUnalignedCheckpoints();
        if (!config.getCheckpointStorage().isBlank()) {
            env.getCheckpointConfig().setCheckpointStorage(config.getCheckpointStorage());
        }
        env.getCheckpointConfig().enableExternalizedCheckpoints(
                config.isExternalizedCheckpointCleanupRetain()
                        ? ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
                        : ExternalizedCheckpointCleanup.DELETE_ON_CANCELLATION);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, 10000L));
    }
}
