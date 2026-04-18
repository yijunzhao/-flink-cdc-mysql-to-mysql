package com.rongzer.flink.job.rule;

import com.rongzer.flink.job.config.SyncJobConfig;
import com.rongzer.flink.job.meta.ColumnDefinition;
import com.rongzer.flink.job.meta.TableDefinition;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ColumnRuleEngineTest {

    private final ColumnRuleEngine engine = new ColumnRuleEngine();

    @Test
    void shouldApplyFilterRenameTransformAndRowFilter() {
        SyncJobConfig config = SyncJobConfig.load(properties(
                "sync.columns.include.users", "id,username,email,mobile,status",
                "sync.columns.exclude.users", "status",
                "sync.columns.rename.users", "username:user_name",
                "sync.columns.transform.users.email", "REGEXP_REPLACE(${col}, '(^.).*(@.*$)', '$1****$2')",
                "sync.rows.filter.users", "status = 1",
                "sync.table-mappings", "users=dim.user_snapshot"));

        List<ColumnDefinition> sourceColumns = List.of(
                column("id", true),
                column("username", false),
                column("email", false),
                column("mobile", false),
                column("status", false));

        TableDefinition tableDefinition = engine.buildTableDefinition(config, "source_db", "users", sourceColumns);

        assertEquals("dim", tableDefinition.targetDatabaseName());
        assertEquals("user_snapshot", tableDefinition.targetTableName());
        assertEquals(4, tableDefinition.columns().size());
        assertEquals("user_name", tableDefinition.columns().get(1).targetColumnName());
        assertTrue(tableDefinition.columns().stream()
                .filter(column -> "email".equals(column.sourceColumnName()))
                .findFirst()
                .orElseThrow()
                .hasTransformExpression());
        assertEquals("status = 1", tableDefinition.optionalRowFilter().orElseThrow());
    }

    @Test
    void shouldRejectDuplicateTargetColumnsAfterRename() {
        SyncJobConfig config = SyncJobConfig.load(properties(
                "sync.columns.rename.orders", "order_no:biz_no,trade_no:biz_no"));

        List<ColumnDefinition> sourceColumns = List.of(
                column("id", true),
                column("order_no", false),
                column("trade_no", false));

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> engine.buildTableDefinition(config, "source_db", "orders", sourceColumns));

        assertTrue(exception.getMessage().contains("目标字段名存在重复"));
    }

    @Test
    void shouldRejectPrimaryKeyRemovedByColumnFilter() {
        SyncJobConfig config = SyncJobConfig.load(properties(
                "sync.columns.include.orders", "order_no,amount"));

        List<ColumnDefinition> sourceColumns = List.of(
                column("id", true),
                column("order_no", false),
                column("amount", false));

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> engine.buildTableDefinition(config, "source_db", "orders", sourceColumns));

        assertTrue(exception.getMessage().contains("主键被排除"));
    }

    @Test
    void shouldRejectRenameConfigReferencingUnknownSourceColumn() {
        SyncJobConfig config = SyncJobConfig.load(properties(
                "sync.columns.rename.orders", "not_exists:new_name"));

        List<ColumnDefinition> sourceColumns = List.of(
                column("id", true),
                column("order_no", false));

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> engine.buildTableDefinition(config, "source_db", "orders", sourceColumns));

        assertTrue(exception.getMessage().contains("not_exists"));
    }

    @Test
    void shouldRejectTransformConfigReferencingUnknownSourceColumn() {
        SyncJobConfig config = SyncJobConfig.load(properties(
                "sync.columns.transform.orders.not_exists", "UPPER(${col})"));

        List<ColumnDefinition> sourceColumns = List.of(
                column("id", true),
                column("order_no", false));

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> engine.buildTableDefinition(config, "source_db", "orders", sourceColumns));

        assertTrue(exception.getMessage().contains("not_exists"));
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
