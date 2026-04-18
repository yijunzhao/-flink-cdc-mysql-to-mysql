package com.rongzer.flink.job.rule;

import com.rongzer.flink.job.config.SyncJobConfig;
import com.rongzer.flink.job.meta.ColumnDefinition;
import com.rongzer.flink.job.meta.TableDefinition;

import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 字段规则引擎。
 *
 * <p>负责把源端原始字段元数据转换为“最终同步字段计划”，包括：
 * <p>- 字段白名单 / 黑名单过滤
 * <p>- 字段重命名
 * <p>- 字段值转换 / 脱敏表达式
 * <p>- 行级过滤表达式挂载
 *
 * <p>设计目标是让 MysqlSchemaLoader 只负责读取元数据，
 * 而规则如何应用由独立组件负责。
 */
public final class ColumnRuleEngine {

    /**
     * 根据源表结构和配置规则，构造最终同步表定义。
     */
    public TableDefinition buildTableDefinition(
            SyncJobConfig config,
            String sourceDatabaseName,
            String sourceTableName,
            List<ColumnDefinition> sourceColumns) {
        List<ColumnDefinition> filteredColumns = applyColumnFilters(config, sourceTableName, sourceColumns);
        List<ColumnDefinition> mappedColumns = applyColumnMappings(config, sourceTableName, filteredColumns);

        String targetMapping = config.getTargetTableMapping(sourceTableName).orElse(sourceTableName);
        String rowFilter = config.getRowFilter(sourceTableName).orElse(null);
        String targetDatabaseName = config.getSink().database();
        String targetTableName = targetMapping;
        if (targetMapping.contains(".")) {
            String[] pair = targetMapping.split("\\.", 2);
            targetDatabaseName = pair[0].trim();
            targetTableName = pair[1].trim();
        }

        return new TableDefinition(
                sourceDatabaseName,
                sourceTableName,
                targetDatabaseName,
                targetTableName,
                mappedColumns,
                rowFilter);
    }

    /**
     * 应用字段白名单 / 黑名单过滤。
     */
    public List<ColumnDefinition> applyColumnFilters(
            SyncJobConfig config,
            String tableName,
            List<ColumnDefinition> columns) {
        Set<String> includeColumns = config.getIncludedColumns(tableName).orElse(Set.of());
        Set<String> excludeColumns = config.getExcludedColumns(tableName).orElse(Set.of());

        List<ColumnDefinition> filtered = columns.stream()
                .filter(column -> includeColumns.isEmpty()
                        || includeColumns.contains(column.sourceColumnName().toLowerCase(Locale.ROOT)))
                .filter(column -> !excludeColumns.contains(column.sourceColumnName().toLowerCase(Locale.ROOT)))
                .collect(Collectors.toList());

        if (filtered.isEmpty()) {
            throw new IllegalArgumentException("表 " + tableName + " 经过字段过滤后无可同步字段。");
        }

        long primaryKeyCount = filtered.stream().filter(ColumnDefinition::primaryKey).count();
        if (primaryKeyCount == 0L) {
            throw new IllegalArgumentException("表 " + tableName + " 经过字段过滤后主键被排除，无法执行实时 upsert。");
        }
        return filtered;
    }

    /**
     * 应用字段重命名与字段值转换规则。
     */
    public List<ColumnDefinition> applyColumnMappings(
            SyncJobConfig config,
            String tableName,
            List<ColumnDefinition> columns) {
        Map<String, String> renameColumns = config.getRenameColumns(tableName);
        Map<String, String> transformColumns = config.getTransformColumns(tableName);
        validateMappingKeys(tableName, columns, renameColumns, transformColumns);

        List<ColumnDefinition> mappedColumns = columns.stream()
                .map(column -> {
                    String sourceColumnName = column.sourceColumnName();
                    String normalizedSourceName = sourceColumnName.toLowerCase(Locale.ROOT);
                    String targetColumnName = renameColumns.getOrDefault(normalizedSourceName, sourceColumnName);
                    String transformExpression = transformColumns.get(normalizedSourceName);
                    return new ColumnDefinition(
                            sourceColumnName,
                            targetColumnName,
                            transformExpression,
                            column.dataType(),
                            column.columnType(),
                            column.numericPrecision(),
                            column.numericScale(),
                            column.datetimePrecision(),
                            column.nullable(),
                            column.defaultValue(),
                            column.columnComment(),
                            column.primaryKey());
                })
                .toList();

        validateDuplicateTargetColumns(tableName, mappedColumns);
        return mappedColumns;
    }

    private void validateMappingKeys(
            String tableName,
            List<ColumnDefinition> columns,
            Map<String, String> renameColumns,
            Map<String, String> transformColumns) {
        Set<String> availableColumns = columns.stream()
                .map(column -> column.sourceColumnName().toLowerCase(Locale.ROOT))
                .collect(Collectors.toSet());

        Set<String> invalidRenameColumns = renameColumns.keySet().stream()
                .map(key -> key.toLowerCase(Locale.ROOT))
                .filter(key -> !availableColumns.contains(key))
                .collect(Collectors.toCollection(TreeSet::new));

        if (!invalidRenameColumns.isEmpty()) {
            throw new IllegalArgumentException("琛?" + tableName
                    + " 瀛楁閲嶅懡鍚嶅紩鐢ㄤ簡涓嶅瓨鍦ㄥ垪: " + String.join(", ", invalidRenameColumns));
        }

        Set<String> invalidTransformColumns = transformColumns.keySet().stream()
                .map(key -> key.toLowerCase(Locale.ROOT))
                .filter(key -> !availableColumns.contains(key))
                .collect(Collectors.toCollection(TreeSet::new));

        if (!invalidTransformColumns.isEmpty()) {
            throw new IllegalArgumentException("琛?" + tableName
                    + " 瀛楁杞崲閰嶇疆寮曠敤浜嗕笉瀛樺湪鍒? " + String.join(", ", invalidTransformColumns));
        }
    }

    private void validateDuplicateTargetColumns(String tableName, List<ColumnDefinition> mappedColumns) {
        Set<String> targetColumns = new HashSet<>();
        for (ColumnDefinition column : mappedColumns) {
            String normalizedTarget = column.targetColumnName().toLowerCase(Locale.ROOT);
            if (!targetColumns.add(normalizedTarget)) {
                throw new IllegalArgumentException("表 " + tableName + " 的目标字段名存在重复: " + column.targetColumnName());
            }
        }
    }
}
