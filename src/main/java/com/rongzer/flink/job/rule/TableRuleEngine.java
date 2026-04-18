package com.rongzer.flink.job.rule;

import com.rongzer.flink.job.config.SyncJobConfig;

import java.util.List;
import java.util.regex.Pattern;

/**
 * 表级规则引擎。
 *
 * <p>负责根据 include / exclude 规则筛选需要参与同步的源表。
 */
public final class TableRuleEngine {

    public List<String> filterTables(SyncJobConfig config, List<String> candidateTables) {
        Pattern includePattern = config.getIncludeTables();
        Pattern excludePattern = config.getExcludeTables();

        List<String> matchedTables = candidateTables.stream()
                .filter(tableName -> includePattern.matcher(tableName).matches())
                .filter(tableName -> !excludePattern.matcher(tableName).matches())
                .toList();

        if (matchedTables.isEmpty()) {
            throw new IllegalArgumentException("未匹配到需要同步的表，请检查 sync.include-tables / sync.exclude-tables。");
        }
        return matchedTables;
    }
}
