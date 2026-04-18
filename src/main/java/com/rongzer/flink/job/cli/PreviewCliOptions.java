package com.rongzer.flink.job.cli;

import com.rongzer.flink.job.config.SyncJobConfig;
import com.rongzer.flink.job.config.SyncJobConfig.PreviewFormat;
import com.rongzer.flink.job.config.SyncJobConfig.PreviewOptions;

import java.util.List;
import java.util.Optional;

/**
 * 预览子命令参数解析结果。
 *
 * <p>第六版优化中，为了让“同步计划核对”可以独立于 Flink 作业启动执行，
 * 增加了轻量级 CLI 子命令：{@code preview-plan}。
 *
 * <p>该类只负责解析命令行参数与生成预览配置覆写项，不关心同步计划本身如何构建。
 */
public record PreviewCliOptions(
        boolean previewCommand,
        Optional<Boolean> stdout,
        Optional<PreviewFormat> stdoutFormat,
        Optional<List<PreviewFormat>> exportFormats,
        Optional<String> outputFile) {

    /**
     * 解析命令行参数。
     *
     * <p>支持示例：
     * <p>- {@code preview-plan --config=/opt/flink/conf/mysql-sync.properties}
     * <p>- {@code preview-plan --config=... --stdout-format=markdown}
     * <p>- {@code preview-plan --config=... --export-formats=json,markdown --output=/tmp/sync-plan}
     * <p>- {@code preview-plan --config=... --format=json}
     */
    public static PreviewCliOptions parse(String[] args) {
        boolean previewCommand = false;
        Optional<Boolean> stdout = Optional.empty();
        Optional<PreviewFormat> stdoutFormat = Optional.empty();
        Optional<List<PreviewFormat>> exportFormats = Optional.empty();
        Optional<String> outputFile = Optional.empty();

        for (String arg : args) {
            if (arg == null || arg.isBlank()) {
                continue;
            }
            if ("preview-plan".equals(arg)) {
                previewCommand = true;
                continue;
            }
            if (arg.startsWith("--stdout=")) {
                stdout = Optional.of(Boolean.parseBoolean(arg.substring("--stdout=".length()).trim()));
                continue;
            }
            if (arg.startsWith("--stdout-format=")) {
                stdoutFormat = Optional.of(PreviewFormat.parse(arg.substring("--stdout-format=".length())));
                continue;
            }
            if (arg.startsWith("--export-formats=")) {
                exportFormats = Optional.of(SyncJobConfig.parsePreviewFormats(arg.substring("--export-formats=".length())));
                continue;
            }
            if (arg.startsWith("--output=")) {
                outputFile = Optional.of(arg.substring("--output=".length()).trim());
                continue;
            }
            if (arg.startsWith("--format=")) {
                List<PreviewFormat> formats = SyncJobConfig.parsePreviewFormats(arg.substring("--format=".length()));
                exportFormats = Optional.of(formats);
                stdoutFormat = Optional.of(formats.get(0));
            }
        }
        return new PreviewCliOptions(previewCommand, stdout, stdoutFormat, exportFormats, outputFile);
    }

    /**
     * 基于原有配置生成 CLI 覆写后的预览配置。
     */
    public PreviewOptions merge(PreviewOptions base) {
        return new PreviewOptions(
                true,
                stdout.orElse(base.stdout()),
                stdoutFormat.orElse(base.stdoutFormat()),
                exportFormats.orElse(base.exportFormats()),
                outputFile.orElse(base.outputFile()),
                true);
    }
}
