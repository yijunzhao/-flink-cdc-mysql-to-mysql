package com.rongzer.flink.job.config;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * 同步作业总配置对象。
 *
 * <p>第二版重构后，该类不再把所有字段平铺在一个大对象里，
 * 而是拆分为多个职责更清晰的子配置：
 * <p>- source：源库连接配置
 * <p>- sink：目标库连接配置
 * <p>- sync：同步规则配置
 * <p>- sinkWrite：JDBC sink 写入配置
 * <p>- checkpoint：Checkpoint 配置
 *
 * <p>这样做的好处：
 * <p>1. 降低单个类的复杂度
 * <p>2. 更便于后续扩展新配置
 * <p>3. 更利于做规则层单元测试
 */
public final class SyncJobConfig {

    private final DbConfig source;
    private final DbConfig sink;
    private final SyncOptions sync;
    private final SinkWriteOptions sinkWrite;
    private final CheckpointOptions checkpoint;
    private final PreviewOptions preview;

    private SyncJobConfig(
            DbConfig source,
            DbConfig sink,
            SyncOptions sync,
            SinkWriteOptions sinkWrite,
            CheckpointOptions checkpoint,
            PreviewOptions preview) {
        this.source = source;
        this.sink = sink;
        this.sync = sync;
        this.sinkWrite = sinkWrite;
        this.checkpoint = checkpoint;
        this.preview = preview;
    }

    /**
     * 从命令行指定的配置文件或默认 classpath 配置中加载作业配置。
     */
    public static SyncJobConfig load(String[] args) throws IOException {
        Properties properties = new Properties();
        Path configPath = extractConfigPath(args).orElse(null);

        if (configPath != null) {
            try (InputStream inputStream = Files.newInputStream(configPath)) {
                properties.load(inputStream);
            }
        } else {
            try (InputStream inputStream = SyncJobConfig.class.getClassLoader()
                    .getResourceAsStream("application.properties")) {
                if (inputStream == null) {
                    throw new IllegalArgumentException("未找到配置文件，请通过 --config 指定外部配置文件。");
                }
                properties.load(inputStream);
            }
        }
        return load(properties);
    }

    /**
     * 从 Properties 中加载配置。
     *
     * <p>该方法主要用于单元测试与未来更灵活的配置装配。
     */
    public static SyncJobConfig load(Properties properties) {
        DbConfig source = new DbConfig(
                require(properties, "source.host"),
                integer(properties, "source.port", 3306),
                require(properties, "source.username"),
                require(properties, "source.password"),
                require(properties, "source.database"));

        DbConfig sink = new DbConfig(
                require(properties, "sink.host"),
                integer(properties, "sink.port", 3306),
                require(properties, "sink.username"),
                require(properties, "sink.password"),
                require(properties, "sink.database"));

        SyncOptions sync = new SyncOptions(
                Pattern.compile(properties.getProperty("sync.include-tables", ".*")),
                Pattern.compile(properties.getProperty("sync.exclude-tables", "^$")),
                properties.getProperty("sync.startup-mode", "initial"),
                properties.getProperty("sync.server-id-range", "5401-5404"),
                properties.getProperty("sync.server-time-zone", "Asia/Shanghai"),
                integer(properties, "sync.parallelism", 1),
                bool(properties, "sync.auto-create-tables", true),
                parseTableMappings(properties.getProperty("sync.table-mappings", "")),
                parseColumns(properties, "sync.columns.include."),
                parseColumns(properties, "sync.columns.exclude."),
                parseRowFilters(properties, "sync.rows.filter."),
                parseRenameColumns(properties, "sync.columns.rename."),
                parseTransformColumns(properties, "sync.columns.transform."));

        SinkWriteOptions sinkWrite = new SinkWriteOptions(
                integer(properties, "sink.buffer-flush.max-rows", 1000),
                properties.getProperty("sink.buffer-flush.interval", "1s"),
                integer(properties, "sink.max-retries", 3));

        CheckpointOptions checkpoint = new CheckpointOptions(
                bool(properties, "checkpoint.enabled", true),
                duration(properties, "checkpoint.interval", "30s"),
                duration(properties, "checkpoint.timeout", "10min"),
                duration(properties, "checkpoint.min-pause", "5s"),
                integer(properties, "checkpoint.max-concurrent", 1),
                bool(properties, "checkpoint.externalized.retained", true),
                integer(properties, "checkpoint.tolerable-failures", 3),
                properties.getProperty("checkpoint.storage", "").trim());

        PreviewOptions preview = new PreviewOptions(
                bool(properties, "preview.enabled", true),
                bool(properties, "preview.stdout", true),
                PreviewFormat.parse(properties.getProperty("preview.stdout-format", "text")),
                parsePreviewFormats(properties.getProperty("preview.export-formats", "text")),
                properties.getProperty("preview.output-file", "").trim(),
                bool(properties, "preview.only", false));

        validate(sync, sinkWrite, checkpoint);
        return new SyncJobConfig(source, sink, sync, sinkWrite, checkpoint, preview);
    }

    /**
     * 从命令行参数中提取配置文件路径。
     * 支持：
     * - --config=/path/file.properties
     * - --config /path/file.properties
     */
    private static Optional<Path> extractConfigPath(String[] args) {
        for (int index = 0; index < args.length; index++) {
            String arg = args[index];
            if (arg == null) {
                continue;
            }
            if (arg.startsWith("--config=")) {
                return Optional.of(Path.of(arg.substring("--config=".length())));
            }
            if ("--config".equals(arg) && index + 1 < args.length && Objects.nonNull(args[index + 1])) {
                return Optional.of(Path.of(args[index + 1]));
            }
        }
        return Optional.empty();
    }

    private static String require(Properties properties, String key) {
        String value = properties.getProperty(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("缺少必填配置: " + key);
        }
        return value.trim();
    }

    private static int integer(Properties properties, String key, int defaultValue) {
        String value = properties.getProperty(key);
        return value == null || value.isBlank() ? defaultValue : Integer.parseInt(value.trim());
    }

    private static boolean bool(Properties properties, String key, boolean defaultValue) {
        String value = properties.getProperty(key);
        return value == null || value.isBlank() ? defaultValue : Boolean.parseBoolean(value.trim());
    }

    private static Duration duration(Properties properties, String key, String defaultValue) {
        return parseDuration(properties.getProperty(key, defaultValue).trim());
    }

    static Duration parseDuration(String value) {
        String normalized = value.trim().toLowerCase(Locale.ROOT);
        if (normalized.endsWith("ms")) {
            return Duration.ofMillis(Long.parseLong(normalized.substring(0, normalized.length() - 2).trim()));
        }
        if (normalized.endsWith("s")) {
            return Duration.ofSeconds(Long.parseLong(normalized.substring(0, normalized.length() - 1).trim()));
        }
        if (normalized.endsWith("min")) {
            return Duration.ofMinutes(Long.parseLong(normalized.substring(0, normalized.length() - 3).trim()));
        }
        if (normalized.endsWith("m")) {
            return Duration.ofMinutes(Long.parseLong(normalized.substring(0, normalized.length() - 1).trim()));
        }
        if (normalized.endsWith("h")) {
            return Duration.ofHours(Long.parseLong(normalized.substring(0, normalized.length() - 1).trim()));
        }
        return Duration.ofMillis(Long.parseLong(normalized));
    }

    static Map<String, String> parseTableMappings(String rawValue) {
        Map<String, String> mappings = new LinkedHashMap<>();
        if (rawValue == null || rawValue.isBlank()) {
            return mappings;
        }
        for (String segment : rawValue.split(",")) {
            String mapping = segment.trim();
            if (mapping.isEmpty()) {
                continue;
            }
            String[] pair = mapping.split("=", 2);
            if (pair.length != 2) {
                throw new IllegalArgumentException("sync.table-mappings 配置格式错误: " + mapping);
            }
            String sourceTable = pair[0].trim().toLowerCase(Locale.ROOT);
            String targetTable = pair[1].trim();
            if (sourceTable.isEmpty() || targetTable.isEmpty()) {
                throw new IllegalArgumentException("sync.table-mappings contains empty entry: " + mapping);
            }
            if (targetTable.contains(".")) {
                String[] targetPair = targetTable.split("\\.", 2);
                if (targetPair[0].trim().isEmpty() || targetPair[1].trim().isEmpty()) {
                    throw new IllegalArgumentException("sync.table-mappings invalid cross-database format: " + mapping);
                }
            }
            mappings.put(sourceTable, targetTable);
        }
        return mappings;
    }

    static Map<String, Set<String>> parseColumns(Properties properties, String prefix) {
        Map<String, Set<String>> columns = new LinkedHashMap<>();
        for (String key : properties.stringPropertyNames()) {
            if (!key.startsWith(prefix)) {
                continue;
            }
            String tableName = key.substring(prefix.length()).trim().toLowerCase(Locale.ROOT);
            String value = properties.getProperty(key, "");
            Set<String> items = new LinkedHashSet<>();
            for (String column : value.split(",")) {
                String normalized = column.trim();
                if (!normalized.isEmpty()) {
                    items.add(normalized.toLowerCase(Locale.ROOT));
                }
            }
            columns.put(tableName, items);
        }
        return columns;
    }

    static Map<String, String> parseRowFilters(Properties properties, String prefix) {
        Map<String, String> rowFilters = new LinkedHashMap<>();
        for (String key : properties.stringPropertyNames()) {
            if (!key.startsWith(prefix)) {
                continue;
            }
            String tableName = key.substring(prefix.length()).trim().toLowerCase(Locale.ROOT);
            String expression = properties.getProperty(key, "").trim();
            if (!expression.isEmpty()) {
                rowFilters.put(tableName, expression);
            }
        }
        return rowFilters;
    }

    static Map<String, Map<String, String>> parseRenameColumns(Properties properties, String prefix) {
        Map<String, Map<String, String>> mappings = new LinkedHashMap<>();
        for (String key : properties.stringPropertyNames()) {
            if (!key.startsWith(prefix)) {
                continue;
            }
            String tableName = key.substring(prefix.length()).trim().toLowerCase(Locale.ROOT);
            Map<String, String> tableMappings = new LinkedHashMap<>();
            String value = properties.getProperty(key, "");
            for (String item : value.split(",")) {
                String mapping = item.trim();
                if (mapping.isEmpty()) {
                    continue;
                }
                String[] pair = mapping.split(":", 2);
                if (pair.length != 2) {
                    throw new IllegalArgumentException("字段重命名配置格式错误: " + mapping);
                }
                tableMappings.put(pair[0].trim().toLowerCase(Locale.ROOT), pair[1].trim());
            }
            mappings.put(tableName, tableMappings);
        }
        return mappings;
    }

    static Map<String, Map<String, String>> parseTransformColumns(Properties properties, String prefix) {
        Map<String, Map<String, String>> mappings = new LinkedHashMap<>();
        for (String key : properties.stringPropertyNames()) {
            if (!key.startsWith(prefix)) {
                continue;
            }
            String suffix = key.substring(prefix.length()).trim();
            int firstDot = suffix.indexOf('.');
            if (firstDot <= 0 || firstDot >= suffix.length() - 1) {
                throw new IllegalArgumentException("字段转换配置格式错误，必须为 sync.columns.transform.<表名>.<字段名>");
            }
            String tableName = suffix.substring(0, firstDot).trim().toLowerCase(Locale.ROOT);
            String columnName = suffix.substring(firstDot + 1).trim().toLowerCase(Locale.ROOT);
            String expression = properties.getProperty(key, "").trim();
            if (!expression.isEmpty()) {
                mappings.computeIfAbsent(tableName, ignored -> new LinkedHashMap<>())
                        .put(columnName, expression);
            }
        }
        return mappings;
    }

    /**
     * 解析同步计划预览导出格式。
     *
     * <p>支持配置示例：
     * <p>- {@code text}
     * <p>- {@code json,markdown}
     * <p>- 空值时回退为 {@code text}
     */
    public static List<PreviewFormat> parsePreviewFormats(String rawValue) {
        LinkedHashSet<PreviewFormat> formats = new LinkedHashSet<>();
        if (rawValue == null || rawValue.isBlank()) {
            formats.add(PreviewFormat.TEXT);
            return List.copyOf(formats);
        }
        for (String item : rawValue.split(",")) {
            String normalized = item.trim();
            if (!normalized.isEmpty()) {
                formats.add(PreviewFormat.parse(normalized));
            }
        }
        if (formats.isEmpty()) {
            formats.add(PreviewFormat.TEXT);
        }
        return List.copyOf(formats);
    }

    public DbConfig getSource() {
        return source;
    }

    public DbConfig getSink() {
        return sink;
    }

    public SyncOptions getSync() {
        return sync;
    }

    public SinkWriteOptions getSinkWrite() {
        return sinkWrite;
    }

    public CheckpointOptions getCheckpoint() {
        return checkpoint;
    }

    public PreviewOptions getPreview() {
        return preview;
    }

    /**
     * 返回应用了预览配置覆写后的新配置对象。
     *
     * <p>用于 CLI 子命令场景：基础配置仍然来自 properties，
     * 但允许命令行只覆盖 preview 相关配置，而不影响其它同步语义。
     */
    public SyncJobConfig withPreview(PreviewOptions newPreview) {
        return new SyncJobConfig(source, sink, sync, sinkWrite, checkpoint, newPreview);
    }

    public Pattern getIncludeTables() {
        return sync.includeTables();
    }

    public Pattern getExcludeTables() {
        return sync.excludeTables();
    }

    public String getStartupMode() {
        return sync.startupMode();
    }

    public String getServerIdRange() {
        return sync.serverIdRange();
    }

    public String getServerIdRangeFor(int tableIndex) {
        int[] range = parseServerIdRange(sync.serverIdRange());
        int start = range[0];
        int end = range[1];
        if (start == end) {
            int value = start + tableIndex;
            return String.valueOf(value);
        }
        int width = Math.max(1, end - start + 1);
        int offset = tableIndex * width;
        return (start + offset) + "-" + (end + offset);
    }

    public String getServerTimeZone() {
        return sync.serverTimeZone();
    }

    public int getParallelism() {
        return sync.parallelism();
    }

    public boolean isAutoCreateTables() {
        return sync.autoCreateTables();
    }

    public int getSinkBufferFlushMaxRows() {
        return sinkWrite.bufferFlushMaxRows();
    }

    public String getSinkBufferFlushInterval() {
        return sinkWrite.bufferFlushInterval();
    }

    public int getSinkMaxRetries() {
        return sinkWrite.maxRetries();
    }

    public boolean isCheckpointEnabled() {
        return checkpoint.enabled();
    }

    public Duration getCheckpointInterval() {
        return checkpoint.interval();
    }

    public Duration getCheckpointTimeout() {
        return checkpoint.timeout();
    }

    public Duration getMinPauseBetweenCheckpoints() {
        return checkpoint.minPause();
    }

    public int getMaxConcurrentCheckpoints() {
        return checkpoint.maxConcurrent();
    }

    public boolean isExternalizedCheckpointCleanupRetain() {
        return checkpoint.externalizedRetained();
    }

    public int getTolerableCheckpointFailureNumber() {
        return checkpoint.tolerableFailures();
    }

    public String getCheckpointStorage() {
        return checkpoint.storage();
    }

    public Map<String, String> getTableMappings() {
        return sync.tableMappings();
    }

    public Optional<String> getTargetTableMapping(String sourceTableName) {
        return Optional.ofNullable(sync.tableMappings().get(sourceTableName.toLowerCase(Locale.ROOT)));
    }

    public Optional<Set<String>> getIncludedColumns(String sourceTableName) {
        return Optional.ofNullable(sync.includeColumns().get(sourceTableName.toLowerCase(Locale.ROOT)));
    }

    public Optional<Set<String>> getExcludedColumns(String sourceTableName) {
        return Optional.ofNullable(sync.excludeColumns().get(sourceTableName.toLowerCase(Locale.ROOT)));
    }

    public Optional<String> getRowFilter(String sourceTableName) {
        return Optional.ofNullable(sync.rowFilters().get(sourceTableName.toLowerCase(Locale.ROOT)));
    }

    public Map<String, String> getRenameColumns(String sourceTableName) {
        return sync.renameColumns().getOrDefault(sourceTableName.toLowerCase(Locale.ROOT), Map.of());
    }

    public Map<String, String> getTransformColumns(String sourceTableName) {
        return sync.transformColumns().getOrDefault(sourceTableName.toLowerCase(Locale.ROOT), Map.of());
    }

    public String getSourceJdbcUrl() {
        return "jdbc:mysql://" + source.host() + ":" + source.port() + "/" + source.database()
                + "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=" + sync.serverTimeZone();
    }

    public String getSinkJdbcUrl() {
        return getSinkJdbcUrl(sink.database());
    }

    public String getSinkJdbcUrl(String databaseName) {
        return "jdbc:mysql://" + sink.host() + ":" + sink.port() + "/" + databaseName
                + "?useSSL=false&allowPublicKeyRetrieval=true&rewriteBatchedStatements=true&serverTimezone=" + sync.serverTimeZone();
    }

    public boolean isPreviewEnabled() {
        return preview.enabled();
    }

    public boolean isPreviewStdout() {
        return preview.stdout();
    }

    public String getPreviewOutputFile() {
        return preview.outputFile();
    }

    public PreviewFormat getPreviewStdoutFormat() {
        return preview.stdoutFormat();
    }

    public List<PreviewFormat> getPreviewExportFormats() {
        return preview.exportFormats();
    }

    public boolean isPreviewOnly() {
        return preview.previewOnly();
    }

    private static void validate(SyncOptions sync, SinkWriteOptions sinkWrite, CheckpointOptions checkpoint) {
        validateServerIdRange(sync.serverIdRange());
        validateStartupMode(sync.startupMode());
        if (sync.parallelism() <= 0) {
            throw new IllegalArgumentException("sync.parallelism must be greater than 0");
        }
        if (sinkWrite.bufferFlushMaxRows() <= 0) {
            throw new IllegalArgumentException("sink.buffer-flush.max-rows must be greater than 0");
        }
        if (sinkWrite.maxRetries() < 0) {
            throw new IllegalArgumentException("sink.max-retries must be greater than or equal to 0");
        }
        if (checkpoint.enabled()) {
            if (checkpoint.interval().isZero() || checkpoint.interval().isNegative()) {
                throw new IllegalArgumentException("checkpoint.interval must be greater than 0");
            }
            if (checkpoint.timeout().isZero() || checkpoint.timeout().isNegative()) {
                throw new IllegalArgumentException("checkpoint.timeout must be greater than 0");
            }
        }
    }

    private static void validateStartupMode(String startupMode) {
        String normalized = startupMode == null ? "" : startupMode.trim().toLowerCase(Locale.ROOT);
        Set<String> supported = Set.of("initial", "latest-offset", "earliest-offset", "specific-offset", "timestamp");
        if (!supported.contains(normalized)) {
            throw new IllegalArgumentException("Unsupported sync.startup-mode: " + startupMode);
        }
    }

    private static void validateServerIdRange(String serverIdRange) {
        parseServerIdRange(serverIdRange);
    }

    private static int[] parseServerIdRange(String serverIdRange) {
        if (serverIdRange == null || serverIdRange.isBlank()) {
            throw new IllegalArgumentException("sync.server-id-range cannot be blank");
        }
        String[] range = serverIdRange.trim().split("-", 2);
        try {
            if (range.length == 1) {
                int value = Integer.parseInt(range[0].trim());
                if (value <= 0) {
                    throw new IllegalArgumentException("sync.server-id-range must be positive: " + serverIdRange);
                }
                return new int[]{value, value};
            }
            int start = Integer.parseInt(range[0].trim());
            int end = Integer.parseInt(range[1].trim());
            if (start <= 0 || end <= 0 || start > end) {
                throw new IllegalArgumentException("sync.server-id-range invalid: " + serverIdRange);
            }
            return new int[]{start, end};
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("sync.server-id-range format error: " + serverIdRange, exception);
        }
    }

    /**
     * 数据库连接基础配置。
     */
    public record DbConfig(String host, int port, String username, String password, String database) {
    }

    /**
     * 同步规则配置。
     */
    public record SyncOptions(
            Pattern includeTables,
            Pattern excludeTables,
            String startupMode,
            String serverIdRange,
            String serverTimeZone,
            int parallelism,
            boolean autoCreateTables,
            Map<String, String> tableMappings,
            Map<String, Set<String>> includeColumns,
            Map<String, Set<String>> excludeColumns,
            Map<String, String> rowFilters,
            Map<String, Map<String, String>> renameColumns,
            Map<String, Map<String, String>> transformColumns) {
    }

    /**
     * JDBC sink 写入配置。
     */
    public record SinkWriteOptions(
            int bufferFlushMaxRows,
            String bufferFlushInterval,
            int maxRetries) {
    }

    /**
     * Checkpoint 配置。
     */
    public record CheckpointOptions(
            boolean enabled,
            Duration interval,
            Duration timeout,
            Duration minPause,
            int maxConcurrent,
            boolean externalizedRetained,
            int tolerableFailures,
            String storage) {
    }

    /**
     * 同步计划预览配置。
     */
    public record PreviewOptions(
            boolean enabled,
            boolean stdout,
            PreviewFormat stdoutFormat,
            List<PreviewFormat> exportFormats,
            String outputFile,
            boolean previewOnly) {
    }

    /**
     * 同步计划预览导出格式。
     */
    public enum PreviewFormat {
        TEXT("txt"),
        JSON("json"),
        MARKDOWN("md");

        private final String extension;

        PreviewFormat(String extension) {
            this.extension = extension;
        }

        public String extension() {
            return extension;
        }

        public static PreviewFormat parse(String value) {
            String normalized = value == null ? "" : value.trim().toLowerCase(Locale.ROOT);
            return switch (normalized) {
                case "", "text", "txt" -> TEXT;
                case "json" -> JSON;
                case "markdown", "md" -> MARKDOWN;
                default -> throw new IllegalArgumentException("不支持的预览导出格式: " + value);
            };
        }
    }
}
