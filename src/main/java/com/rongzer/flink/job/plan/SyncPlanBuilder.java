package com.rongzer.flink.job.plan;

import com.rongzer.flink.job.config.SyncJobConfig;
import com.rongzer.flink.job.meta.TableDefinition;
import com.rongzer.flink.job.rule.ColumnRuleEngine;
import com.rongzer.flink.job.rule.TableRuleEngine;

import java.util.List;

/**
 * 同步计划构建器。
 *
 * <p>统一负责把：
 * <p>- 候选源表列表
 * <p>- 源表原始元数据
 * <p>- 表级规则
 * <p>- 字段级规则
 * 转换成最终可执行的 SyncPlan。
 */
public final class SyncPlanBuilder {

    private final TableRuleEngine tableRuleEngine;
    private final ColumnRuleEngine columnRuleEngine;

    public SyncPlanBuilder() {
        this(new TableRuleEngine(), new ColumnRuleEngine());
    }

    public SyncPlanBuilder(TableRuleEngine tableRuleEngine, ColumnRuleEngine columnRuleEngine) {
        this.tableRuleEngine = tableRuleEngine;
        this.columnRuleEngine = columnRuleEngine;
    }

    public SyncPlan build(
            SyncJobConfig config,
            List<String> candidateTables,
            List<SourceTableMeta> sourceTableMetas) {
        List<String> filteredTables = tableRuleEngine.filterTables(config, candidateTables);

        List<TableDefinition> tableDefinitions = sourceTableMetas.stream()
                .filter(meta -> filteredTables.contains(meta.tableName()))
                .map(meta -> columnRuleEngine.buildTableDefinition(
                        config,
                        meta.databaseName(),
                        meta.tableName(),
                        meta.columns()))
                .toList();

        if (tableDefinitions.isEmpty()) {
            throw new IllegalArgumentException("未构建出有效的同步计划，请检查源表元数据和同步规则。");
        }
        return new SyncPlan(tableDefinitions);
    }
}
