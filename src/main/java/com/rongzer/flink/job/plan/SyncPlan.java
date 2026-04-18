package com.rongzer.flink.job.plan;

import com.rongzer.flink.job.meta.TableDefinition;

import java.util.List;

/**
 * 完整同步计划对象。
 *
 * <p>它是“规则应用完成之后”的最终结果，后续 Flink 注册层和建表层都只消费该对象。
 */
public record SyncPlan(List<TableDefinition> tables) {

    public List<String> targetDatabases() {
        return tables.stream()
                .map(TableDefinition::targetDatabaseName)
                .distinct()
                .toList();
    }
}
