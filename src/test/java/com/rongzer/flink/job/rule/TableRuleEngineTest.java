package com.rongzer.flink.job.rule;

import com.rongzer.flink.job.config.SyncJobConfig;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class TableRuleEngineTest {

    private final TableRuleEngine engine = new TableRuleEngine();

    @Test
    void shouldFilterTablesByIncludeAndExcludeRules() {
        SyncJobConfig config = SyncJobConfig.load(properties(
                "sync.include-tables", "orders|users|customer_.*",
                "sync.exclude-tables", "customer_tmp|users"));

        List<String> result = engine.filterTables(
                config,
                List.of("orders", "users", "customer_main", "customer_tmp", "audit_log"));

        assertEquals(List.of("orders", "customer_main"), result);
    }

    @Test
    void shouldFailWhenNoTablesMatched() {
        SyncJobConfig config = SyncJobConfig.load(properties(
                "sync.include-tables", "orders",
                "sync.exclude-tables", "orders"));

        assertThrows(
                IllegalArgumentException.class,
                () -> engine.filterTables(config, List.of("orders", "users")));
    }

    private Properties properties(String... pairs) {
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
        for (int index = 0; index < pairs.length; index += 2) {
            properties.setProperty(pairs[index], pairs[index + 1]);
        }
        return properties;
    }
}
