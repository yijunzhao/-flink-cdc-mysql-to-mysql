package com.rongzer.flink.job.config;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SyncJobConfigTest {

    @Test
    void shouldLoadGroupedConfigObjectsAndRules() {
        Properties properties = baseProperties();
        properties.setProperty("sync.include-tables", "orders|users");
        properties.setProperty("sync.exclude-tables", "^tmp_.*");
        properties.setProperty("sync.startup-mode", "initial");
        properties.setProperty("sync.server-id-range", "6001-6004");
        properties.setProperty("sync.server-time-zone", "Asia/Shanghai");
        properties.setProperty("sync.parallelism", "2");
        properties.setProperty("sync.auto-create-tables", "false");
        properties.setProperty("sync.table-mappings", "orders=ods.orders_rt,users=dim_users");
        properties.setProperty("sync.columns.include.orders", "id,order_no,amount");
        properties.setProperty("sync.columns.exclude.orders", "remark");
        properties.setProperty("sync.rows.filter.orders", "deleted = 0");
        properties.setProperty("sync.columns.rename.orders", "order_no:order_code,amount:pay_amount");
        properties.setProperty("sync.columns.transform.users.mobile", "CONCAT(SUBSTRING(${col},1,3),'****',SUBSTRING(${col},8,4))");
        properties.setProperty("sink.buffer-flush.max-rows", "2000");
        properties.setProperty("sink.buffer-flush.interval", "2s");
        properties.setProperty("sink.max-retries", "5");
        properties.setProperty("checkpoint.enabled", "true");
        properties.setProperty("checkpoint.interval", "45s");
        properties.setProperty("checkpoint.timeout", "15min");
        properties.setProperty("checkpoint.min-pause", "6s");
        properties.setProperty("checkpoint.max-concurrent", "1");
        properties.setProperty("checkpoint.externalized.retained", "true");
        properties.setProperty("checkpoint.tolerable-failures", "4");
        properties.setProperty("checkpoint.storage", "file:///tmp/flink-checkpoints/test");
        properties.setProperty("preview.enabled", "true");
        properties.setProperty("preview.stdout", "false");
        properties.setProperty("preview.stdout-format", "markdown");
        properties.setProperty("preview.export-formats", "json,markdown");
        properties.setProperty("preview.output-file", "target/preview-plan");
        properties.setProperty("preview.only", "true");

        SyncJobConfig config = SyncJobConfig.load(properties);

        assertEquals("source_db", config.getSource().database());
        assertEquals("target_db", config.getSink().database());

        assertTrue(config.getSync().includeTables().matcher("orders").matches());
        assertTrue(config.getSync().excludeTables().matcher("tmp_demo").matches());
        assertEquals("initial", config.getSync().startupMode());
        assertEquals("6001-6004", config.getSync().serverIdRange());
        assertEquals(2, config.getSync().parallelism());
        assertTrue(!config.getSync().autoCreateTables());

        assertEquals("ods.orders_rt", config.getTargetTableMapping("orders").orElseThrow());
        assertEquals(Set.of("id", "order_no", "amount"), config.getIncludedColumns("orders").orElseThrow());
        assertEquals(Set.of("remark"), config.getExcludedColumns("orders").orElseThrow());
        assertEquals("deleted = 0", config.getRowFilter("orders").orElseThrow());
        assertEquals(Map.of("order_no", "order_code", "amount", "pay_amount"), config.getRenameColumns("orders"));
        assertTrue(config.getTransformColumns("users").get("mobile").contains("${col}"));

        assertEquals(2000, config.getSinkWrite().bufferFlushMaxRows());
        assertEquals("2s", config.getSinkWrite().bufferFlushInterval());
        assertEquals(5, config.getSinkWrite().maxRetries());

        assertTrue(config.getCheckpoint().enabled());
        assertEquals(Duration.ofSeconds(45), config.getCheckpoint().interval());
        assertEquals(Duration.ofMinutes(15), config.getCheckpoint().timeout());
        assertEquals("file:///tmp/flink-checkpoints/test", config.getCheckpoint().storage());
        assertTrue(config.getPreview().enabled());
        assertTrue(!config.getPreview().stdout());
        assertEquals(SyncJobConfig.PreviewFormat.MARKDOWN, config.getPreview().stdoutFormat());
        assertEquals(List.of(SyncJobConfig.PreviewFormat.JSON, SyncJobConfig.PreviewFormat.MARKDOWN),
                config.getPreview().exportFormats());
        assertEquals("target/preview-plan", config.getPreview().outputFile());
        assertTrue(config.getPreview().previewOnly());

        assertEquals("6005-6008", config.getServerIdRangeFor(1));
    }

    @Test
    void shouldParseDurationVariants() {
        assertEquals(Duration.ofMillis(500), SyncJobConfig.parseDuration("500ms"));
        assertEquals(Duration.ofSeconds(30), SyncJobConfig.parseDuration("30s"));
        assertEquals(Duration.ofMinutes(10), SyncJobConfig.parseDuration("10min"));
        assertEquals(Duration.ofMinutes(5), SyncJobConfig.parseDuration("5m"));
        assertEquals(Duration.ofHours(2), SyncJobConfig.parseDuration("2h"));
    }

    @Test
    void shouldParsePreviewFormatVariants() {
        assertEquals(List.of(SyncJobConfig.PreviewFormat.TEXT),
                SyncJobConfig.parsePreviewFormats(""));
        assertEquals(List.of(SyncJobConfig.PreviewFormat.JSON, SyncJobConfig.PreviewFormat.MARKDOWN),
                SyncJobConfig.parsePreviewFormats("json,markdown"));
        assertEquals(List.of(SyncJobConfig.PreviewFormat.TEXT),
                SyncJobConfig.parsePreviewFormats("txt,text"));
    }

    @Test
    void shouldRejectInvalidRenameFormat() {
        Properties properties = baseProperties();
        properties.setProperty("sync.columns.rename.orders", "order_no=order_code");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> SyncJobConfig.load(properties));

        assertTrue(exception.getMessage().contains("重命名"));
    }

    @Test
    void shouldRejectInvalidTransformFormat() {
        Properties properties = baseProperties();
        properties.setProperty("sync.columns.transform.orders", "UPPER(${col})");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> SyncJobConfig.load(properties));

        assertTrue(exception.getMessage().contains("转换"));
    }

    @Test
    void shouldRejectInvalidServerIdRange() {
        Properties properties = baseProperties();
        properties.setProperty("sync.server-id-range", "6005-6001");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> SyncJobConfig.load(properties));

        assertTrue(exception.getMessage().contains("server-id-range"));
    }

    @Test
    void shouldRejectUnsupportedStartupMode() {
        Properties properties = baseProperties();
        properties.setProperty("sync.startup-mode", "yesterday");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> SyncJobConfig.load(properties));

        assertTrue(exception.getMessage().contains("startup-mode"));
    }

    @Test
    void shouldRejectInvalidCrossDatabaseTableMapping() {
        Properties properties = baseProperties();
        properties.setProperty("sync.table-mappings", "orders=ods.");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> SyncJobConfig.load(properties));

        assertTrue(exception.getMessage().contains("table-mappings"));
    }

    private Properties baseProperties() {
        Properties properties = new Properties();
        properties.setProperty("source.host", "127.0.0.1");
        properties.setProperty("source.port", "3306");
        properties.setProperty("source.username", "root");
        properties.setProperty("source.password", "123456");
        properties.setProperty("source.database", "source_db");
        properties.setProperty("sink.host", "127.0.0.1");
        properties.setProperty("sink.port", "3306");
        properties.setProperty("sink.username", "root");
        properties.setProperty("sink.password", "123456");
        properties.setProperty("sink.database", "target_db");
        return properties;
    }
}
