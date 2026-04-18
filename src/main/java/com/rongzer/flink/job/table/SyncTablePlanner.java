package com.rongzer.flink.job.table;

import com.rongzer.flink.job.meta.ColumnDefinition;
import com.rongzer.flink.job.meta.TableDefinition;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import static org.apache.flink.table.api.Expressions.$;
import static org.apache.flink.table.api.Expressions.callSql;

/**
 * 负责使用 Table API 构造同步链路。
 *
 * <p>职责包括：
 * <p>- 注册源表和目标表
 * <p>- 构造 select / filter 投影
 * <p>- 将结果加入 StatementSet
 */
public final class SyncTablePlanner {

    private final FlinkTableDescriptorFactory descriptorFactory = new FlinkTableDescriptorFactory();

    public void registerAndAddInsert(
            StreamTableEnvironment tableEnv,
            StatementSet statementSet,
            com.rongzer.flink.job.config.SyncJobConfig config,
            TableDefinition tableDefinition,
            int tableIndex) {
        String sourceTableName = tableDefinition.flinkSourceTableName();
        String sinkTableName = tableDefinition.flinkSinkTableName();

        tableEnv.createTemporaryTable(
                sourceTableName,
                descriptorFactory.buildSourceDescriptor(config, tableDefinition, tableIndex));
        tableEnv.createTemporaryTable(
                sinkTableName,
                descriptorFactory.buildSinkDescriptor(config, tableDefinition));

        Table projectedTable = buildProjectedTable(tableEnv, tableDefinition);
        statementSet.addInsert(sinkTableName, projectedTable);
    }

    private Table buildProjectedTable(StreamTableEnvironment tableEnv, TableDefinition tableDefinition) {
        Table sourceTable = tableEnv.from(tableDefinition.flinkSourceTableName());
        if (tableDefinition.optionalRowFilter().isPresent()) {
            sourceTable = sourceTable.filter(callSql(tableDefinition.optionalRowFilter().orElseThrow()));
        }
        return sourceTable.select(tableDefinition.columns().stream()
                .map(this::projectionExpression)
                .toArray(org.apache.flink.table.expressions.Expression[]::new));
    }

    private org.apache.flink.table.expressions.Expression projectionExpression(ColumnDefinition column) {
        if (column.hasTransformExpression()) {
            return callSql(column.projectionExpressionSql()).as(column.targetColumnName());
        }
        return $(column.sourceColumnName()).as(column.targetColumnName());
    }
}
