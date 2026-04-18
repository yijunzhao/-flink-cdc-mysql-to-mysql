package com.rongzer.flink.job.table;

import com.rongzer.flink.job.config.SyncJobConfig;
import com.rongzer.flink.job.meta.ColumnDefinition;
import com.rongzer.flink.job.meta.TableDefinition;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableDescriptor;

import java.util.List;

/**
 * 负责将项目内部的表定义转换为 Flink 的 Schema 与 TableDescriptor。
 *
 * <p>这样可以避免主类里直接拼接大段 DDL 字符串，
 * 把“表注册”职责收敛到一个独立工厂中。
 */
public final class FlinkTableDescriptorFactory {

    public TableDescriptor buildSourceDescriptor(
            SyncJobConfig config,
            TableDefinition tableDefinition,
            int tableIndex) {
        Schema schema = buildSourceSchema(tableDefinition);
        return TableDescriptor.forConnector("mysql-cdc")
                .schema(schema)
                .option("hostname", config.getSource().host())
                .option("port", String.valueOf(config.getSource().port()))
                .option("username", config.getSource().username())
                .option("password", config.getSource().password())
                .option("database-name", config.getSource().database())
                .option("table-name", tableDefinition.sourceTableName())
                .option("server-id", config.getServerIdRangeFor(tableIndex))
                .option("scan.startup.mode", config.getStartupMode())
                .option("scan.incremental.snapshot.enabled", "true")
                .option("server-time-zone", config.getServerTimeZone())
                .build();
    }

    public TableDescriptor buildSinkDescriptor(SyncJobConfig config, TableDefinition tableDefinition) {
        Schema schema = buildSinkSchema(tableDefinition);
        return TableDescriptor.forConnector("jdbc")
                .schema(schema)
                .option("url", config.getSinkJdbcUrl(tableDefinition.targetDatabaseName()))
                .option("table-name", tableDefinition.targetTableName())
                .option("username", config.getSink().username())
                .option("password", config.getSink().password())
                .option("driver", "com.mysql.cj.jdbc.Driver")
                .option("sink.buffer-flush.max-rows", String.valueOf(config.getSinkBufferFlushMaxRows()))
                .option("sink.buffer-flush.interval", config.getSinkBufferFlushInterval())
                .option("sink.max-retries", String.valueOf(config.getSinkMaxRetries()))
                .build();
    }

    private Schema buildSourceSchema(TableDefinition tableDefinition) {
        Schema.Builder builder = Schema.newBuilder();
        appendColumns(builder, tableDefinition.columns(), false);
        builder.primaryKey(sourcePrimaryKeys(tableDefinition));
        return builder.build();
    }

    private Schema buildSinkSchema(TableDefinition tableDefinition) {
        Schema.Builder builder = Schema.newBuilder();
        appendColumns(builder, tableDefinition.columns(), true);
        builder.primaryKey(targetPrimaryKeys(tableDefinition));
        return builder.build();
    }

    private void appendColumns(Schema.Builder builder, List<ColumnDefinition> columns, boolean sinkSide) {
        for (ColumnDefinition column : columns) {
            if (sinkSide) {
                builder.column(column.targetColumnName(), columnType(column));
            } else {
                builder.column(column.sourceColumnName(), columnType(column));
            }
        }
    }

    private List<String> sourcePrimaryKeys(TableDefinition tableDefinition) {
        return tableDefinition.columns().stream()
                .filter(ColumnDefinition::primaryKey)
                .map(ColumnDefinition::sourceColumnName)
                .toList();
    }

    private List<String> targetPrimaryKeys(TableDefinition tableDefinition) {
        return tableDefinition.columns().stream()
                .filter(ColumnDefinition::primaryKey)
                .map(ColumnDefinition::targetColumnName)
                .toList();
    }

    private String columnType(ColumnDefinition column) {
        StringBuilder builder = new StringBuilder(FlinkTypeStringMapper.toFlinkTypeString(column));
        if (!column.nullable()) {
            builder.append(" NOT NULL");
        }
        return builder.toString();
    }
}
