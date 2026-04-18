package com.rongzer.flink.job.plan;

import com.rongzer.flink.job.config.SyncJobConfig;
import com.rongzer.flink.job.config.SyncJobConfig.PreviewFormat;
import com.rongzer.flink.job.config.SyncJobConfig.PreviewOptions;
import com.rongzer.flink.job.meta.ColumnDefinition;
import com.rongzer.flink.job.meta.TableDefinition;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;

/**
 * 同步计划预览器。
 *
 * <p>负责在作业真正启动前，把最终同步计划导出为可核对的结构化内容。
 * 当前支持三种输出格式：
 * <p>- Text：适合控制台快速浏览
 * <p>- JSON：适合机器解析、归档、接入审批平台
 * <p>- Markdown：适合发给实施/测试/运维同学做上线前核对
 *
 * <p>该类只负责“计划展示”与“计划导出”，不参与实际的 Flink 作业构建。
 */
public final class SyncPlanPreviewer {

    /**
     * 保持旧调用方式兼容：默认渲染为文本格式。
     */
    public String render(SyncPlan syncPlan) {
        return render(syncPlan, PreviewFormat.TEXT);
    }

    /**
     * 按指定格式渲染同步计划。
     */
    public String render(SyncPlan syncPlan, PreviewFormat format) {
        return switch (format) {
            case TEXT -> renderText(syncPlan);
            case JSON -> renderJson(syncPlan);
            case MARKDOWN -> renderMarkdown(syncPlan);
        };
    }

    /**
     * 按配置输出同步计划。
     *
     * <p>支持：
     * <p>- 控制台输出
     * <p>- 单文件或多文件导出
     * <p>- 不同介质使用不同格式
     */
    public void output(SyncJobConfig config, SyncPlan syncPlan) throws IOException {
        output(config.getPreview(), syncPlan);
    }

    /**
     * 按预览配置输出同步计划。
     */
    public void output(PreviewOptions options, SyncPlan syncPlan) throws IOException {
        if (!options.enabled()) {
            return;
        }

        if (options.stdout()) {
            System.out.print(render(syncPlan, options.stdoutFormat()));
        }

        if (!options.outputFile().isBlank()) {
            writeExports(options, syncPlan);
        }
    }

    /**
     * 渲染纯文本预览。
     *
     * <p>优点是人眼快速浏览成本最低，适合日志与控制台。
     */
    public String renderText(SyncPlan syncPlan) {
        StringBuilder builder = new StringBuilder();
        builder.append("========== Sync Plan Preview ==========\n");
        builder.append("tableCount=").append(syncPlan.tables().size()).append('\n');

        for (int index = 0; index < syncPlan.tables().size(); index++) {
            TableDefinition table = syncPlan.tables().get(index);
            builder.append('\n');
            builder.append("[").append(index + 1).append("] ")
                    .append(table.sourceDatabaseName()).append('.').append(table.sourceTableName())
                    .append(" -> ")
                    .append(table.targetDatabaseName()).append('.').append(table.targetTableName())
                    .append('\n');
            builder.append("  rowFilter=")
                    .append(table.optionalRowFilter().orElse("<none>"))
                    .append('\n');
            builder.append("  columns:\n");
            for (ColumnDefinition column : table.columns()) {
                builder.append("    - ")
                        .append(column.sourceColumnName())
                        .append(" -> ")
                        .append(column.targetColumnName());
                if (column.primaryKey()) {
                    builder.append(" [PK]");
                }
                if (column.hasTransformExpression()) {
                    builder.append(" {transform=").append(column.transformExpression()).append("}");
                }
                builder.append('\n');
            }
        }
        builder.append("=======================================\n");
        return builder.toString();
    }

    /**
     * 渲染 JSON 预览。
     *
     * <p>为了避免引入额外 JSON 依赖，这里使用轻量级字符串拼装方式，
     * 输出内容保持稳定、可读、可用于上线前比对。
     */
    public String renderJson(SyncPlan syncPlan) {
        StringBuilder builder = new StringBuilder();
        builder.append("{\n");
        builder.append("  \"tableCount\": ").append(syncPlan.tables().size()).append(",\n");
        builder.append("  \"tables\": [\n");
        for (int index = 0; index < syncPlan.tables().size(); index++) {
            TableDefinition table = syncPlan.tables().get(index);
            builder.append("    {\n");
            builder.append("      \"index\": ").append(index + 1).append(",\n");
            builder.append("      \"sourceDatabase\": ").append(jsonString(table.sourceDatabaseName())).append(",\n");
            builder.append("      \"sourceTable\": ").append(jsonString(table.sourceTableName())).append(",\n");
            builder.append("      \"targetDatabase\": ").append(jsonString(table.targetDatabaseName())).append(",\n");
            builder.append("      \"targetTable\": ").append(jsonString(table.targetTableName())).append(",\n");
            builder.append("      \"rowFilter\": ")
                    .append(table.optionalRowFilter().map(this::jsonString).orElse("null"))
                    .append(",\n");
            builder.append("      \"columns\": [\n");
            for (int columnIndex = 0; columnIndex < table.columns().size(); columnIndex++) {
                ColumnDefinition column = table.columns().get(columnIndex);
                builder.append("        {\n");
                builder.append("          \"sourceColumn\": ").append(jsonString(column.sourceColumnName())).append(",\n");
                builder.append("          \"targetColumn\": ").append(jsonString(column.targetColumnName())).append(",\n");
                builder.append("          \"primaryKey\": ").append(column.primaryKey()).append(",\n");
                builder.append("          \"nullable\": ").append(column.nullable()).append(",\n");
                builder.append("          \"dataType\": ").append(jsonString(column.dataType())).append(",\n");
                builder.append("          \"columnType\": ").append(jsonString(column.columnType())).append(",\n");
                builder.append("          \"transformExpression\": ")
                        .append(column.hasTransformExpression() ? jsonString(column.transformExpression()) : "null")
                        .append("\n");
                builder.append("        }");
                if (columnIndex < table.columns().size() - 1) {
                    builder.append(',');
                }
                builder.append('\n');
            }
            builder.append("      ]\n");
            builder.append("    }");
            if (index < syncPlan.tables().size() - 1) {
                builder.append(',');
            }
            builder.append('\n');
        }
        builder.append("  ]\n");
        builder.append("}\n");
        return builder.toString();
    }

    /**
     * 渲染 Markdown 预览。
     *
     * <p>适合导出为上线核对单，既方便人读，也便于放入 Wiki、Git 仓库或变更单。
     */
    public String renderMarkdown(SyncPlan syncPlan) {
        StringBuilder builder = new StringBuilder();
        builder.append("# 同步计划预览\n\n");
        builder.append("- 同步表数量：").append(syncPlan.tables().size()).append('\n');
        builder.append("- 目标库数量：").append(syncPlan.targetDatabases().size()).append("\n\n");

        for (int index = 0; index < syncPlan.tables().size(); index++) {
            TableDefinition table = syncPlan.tables().get(index);
            builder.append("## ").append(index + 1).append(". ")
                    .append(table.sourceDatabaseName()).append('.').append(table.sourceTableName())
                    .append(" -> ")
                    .append(table.targetDatabaseName()).append('.').append(table.targetTableName())
                    .append("\n\n");
            builder.append("- 行过滤条件：")
                    .append(table.optionalRowFilter().orElse("无"))
                    .append("\n\n");
            builder.append("| 源字段 | 目标字段 | 主键 | 可空 | 类型 | 转换表达式 |\n");
            builder.append("| --- | --- | --- | --- | --- | --- |\n");
            for (ColumnDefinition column : table.columns()) {
                builder.append("| ")
                        .append(escapeMarkdown(column.sourceColumnName())).append(" | ")
                        .append(escapeMarkdown(column.targetColumnName())).append(" | ")
                        .append(column.primaryKey() ? "是" : "否").append(" | ")
                        .append(column.nullable() ? "是" : "否").append(" | ")
                        .append(escapeMarkdown(column.columnType())).append(" | ")
                        .append(escapeMarkdown(column.hasTransformExpression() ? column.transformExpression() : "无"))
                        .append(" |\n");
            }
            builder.append('\n');
        }
        return builder.toString();
    }

    private void writeExports(PreviewOptions options, SyncPlan syncPlan) throws IOException {
        for (PreviewFormat format : options.exportFormats()) {
            Path outputPath = resolveOutputPath(options.outputFile(), options.exportFormats(), format);
            if (outputPath.getParent() != null) {
                Files.createDirectories(outputPath.getParent());
            }
            Files.writeString(outputPath, render(syncPlan, format), StandardCharsets.UTF_8);
        }
    }

    /**
     * 输出路径解析规则：
     * <p>1. 单格式导出时，为兼容旧版本，直接使用原始路径
     * <p>2. 多格式导出时，把配置项视为“基础路径”，自动追加对应扩展名
     */
    private Path resolveOutputPath(String configuredPath, List<PreviewFormat> exportFormats, PreviewFormat format) {
        if (exportFormats.size() <= 1) {
            return Path.of(configuredPath);
        }
        String basePath = stripKnownExtension(configuredPath);
        return Path.of(basePath + "." + format.extension());
    }

    private String stripKnownExtension(String filePath) {
        String normalized = filePath.toLowerCase(Locale.ROOT);
        if (normalized.endsWith(".txt") || normalized.endsWith(".text")
                || normalized.endsWith(".json") || normalized.endsWith(".md")
                || normalized.endsWith(".markdown")) {
            return filePath.substring(0, filePath.lastIndexOf('.'));
        }
        return filePath;
    }

    private String jsonString(String value) {
        return "\"" + escapeJson(value) + "\"";
    }

    private String escapeJson(String value) {
        StringBuilder builder = new StringBuilder();
        for (int index = 0; index < value.length(); index++) {
            char current = value.charAt(index);
            switch (current) {
                case '"' -> builder.append("\\\"");
                case '\\' -> builder.append("\\\\");
                case '\b' -> builder.append("\\b");
                case '\f' -> builder.append("\\f");
                case '\n' -> builder.append("\\n");
                case '\r' -> builder.append("\\r");
                case '\t' -> builder.append("\\t");
                default -> {
                    if (current < 0x20) {
                        builder.append(String.format(Locale.ROOT, "\\u%04x", (int) current));
                    } else {
                        builder.append(current);
                    }
                }
            }
        }
        return builder.toString();
    }

    private String escapeMarkdown(String value) {
        return value
                .replace("\\", "\\\\")
                .replace("|", "\\|")
                .replace("\r", " ")
                .replace("\n", "<br/>");
    }
}
