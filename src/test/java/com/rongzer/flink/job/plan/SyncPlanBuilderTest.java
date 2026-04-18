package com.rongzer.flink.job.plan;

import com.rongzer.flink.job.config.SyncJobConfig;
import com.rongzer.flink.job.meta.ColumnDefinition;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SyncPlanBuilderTest {

    @Test
    void shouldBuildCompleteSyncPlan() {
        SyncJobConfig config = SyncJobConfig.load(properties(
                "sync.include-tables", "orders|users",
                "sync.exclude-tables", "^$",
                "sync.table-mappings", "orders=ods.orders_rt",
                "sync.columns.include.orders", "id,order_no,amount,status",
                "sync.columns.rename.orders", "order_no:order_code",
                "sync.columns.transform.orders.amount", "CAST(${col} AS DECIMAL(18,2))",
                "sync.rows.filter.orders", "status <> 'CANCELLED'"));

        SyncPlanBuilder builder = new SyncPlanBuilder();
        SyncPlan plan = builder.build(
                config,
                List.of("orders", "users", "audit_log"),
                List.of(
                        meta("source_db", "orders", List.of(
                                column("id", true),
                                column("order_no", false),
                                column("amount", false),
                                column("status", false))),
                        meta("source_db", "users", List.of(
                                column("id", true),
                                column("username", false))),
                        meta("source_db", "audit_log", List.of(
                                column("id", true),
                                column("content", false)))
                ));

        assertEquals(2, plan.tables().size());
        assertEquals(List.of("ods", "target_db"), plan.targetDatabases());
        assertEquals("orders_rt", plan.tables().get(0).targetTableName());
        assertTrue(plan.tables().get(0).columns().stream()
                .anyMatch(column -> "order_code".equals(column.targetColumnName())));
        assertEquals("status <> 'CANCELLED'", plan.tables().get(0).optionalRowFilter().orElseThrow());
    }

    private SourceTableMeta meta(String databaseName, String tableName, List<ColumnDefinition> columns) {
        return new SourceTableMeta(databaseName, tableName, columns);
    }

    private ColumnDefinition column(String name, boolean primaryKey) {
        return new ColumnDefinition(
                name,
                name,
                null,
                "varchar",
                "varchar(64)",
                null,
                null,
                null,
                true,
                null,
                null,
                primaryKey);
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
