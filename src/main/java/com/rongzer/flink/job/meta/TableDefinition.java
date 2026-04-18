package com.rongzer.flink.job.meta;

import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * 单张同步表的完整定义。
 *
 * <p>这里同时包含：
 * <p>- 源端库表名
 * <p>- 目标端库表名
 * <p>- 最终参与同步的字段列表
 * <p>- 行级过滤表达式
 */
public record TableDefinition(
        String sourceDatabaseName,
        String sourceTableName,
        String targetDatabaseName,
        String targetTableName,
        List<ColumnDefinition> columns,
        String rowFilter) {

    /** 生成源端 Flink 动态表字段定义片段。 */
    public String flinkSourceColumnsSql() {
        return columns.stream()
                .map(ColumnDefinition::flinkSourceColumnSql)
                .collect(Collectors.joining(",\n"));
    }

    /** 生成目标端 Flink 动态表字段定义片段。 */
    public String flinkSinkColumnsSql() {
        return columns.stream()
                .map(ColumnDefinition::flinkSinkColumnSql)
                .collect(Collectors.joining(",\n"));
    }

    /** 生成源端主键定义。 */
    public String flinkSourcePrimaryKeySql() {
        return buildPrimaryKeySql(false);
    }

    /** 生成目标端主键定义。 */
    public String flinkSinkPrimaryKeySql() {
        return buildPrimaryKeySql(true);
    }

    /** 生成 SELECT 投影字段列表，支持重命名和字段值转换。 */
    public String flinkSelectColumnsSql() {
        return columns.stream()
                .map(ColumnDefinition::flinkSelectProjectionSql)
                .collect(Collectors.joining(", "));
    }

    /** 生成目标端 MySQL 的建表 SQL。 */
    public String mysqlCreateTableSql() {
        StringBuilder builder = new StringBuilder();
        builder.append("CREATE TABLE IF NOT EXISTS `").append(targetTableName).append("` (\n");
        builder.append(columns.stream()
                .map(ColumnDefinition::mysqlColumnSql)
                .collect(Collectors.joining(",\n")));
        builder.append(",\n  PRIMARY KEY (");
        builder.append(columns.stream()
                .filter(ColumnDefinition::primaryKey)
                .map(ColumnDefinition::targetColumnName)
                .map(name -> "`" + name + "`")
                .collect(Collectors.joining(", ")));
        builder.append(")\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
        return builder.toString();
    }

    /** 生成 Flink 内部使用的源临时表名。 */
    public String flinkSourceTableName() {
        return "src_" + normalizeName(sourceTableName);
    }

    /** 生成 Flink 内部使用的目标临时表名。 */
    public String flinkSinkTableName() {
        return "sink_" + normalizeName(targetDatabaseName) + "_" + normalizeName(targetTableName);
    }

    /** 返回“源库.源表”形式的唯一标识。 */
    public String sourceTableMatchName() {
        return sourceDatabaseName + "." + sourceTableName;
    }

    /** 返回“目标库.目标表”形式的目标路径。 */
    public String targetTablePath() {
        return targetDatabaseName + "." + targetTableName;
    }

    /** 返回当前表配置的行级过滤表达式。 */
    public Optional<String> optionalRowFilter() {
        return Optional.ofNullable(rowFilter)
                .map(String::trim)
                .filter(value -> !value.isEmpty());
    }

    /** 将库表名标准化成可安全用于 Flink 临时表名的字符串。 */
    private static String normalizeName(String value) {
        return value.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9_]", "_");
    }

    private String buildPrimaryKeySql(boolean targetSide) {
        List<String> primaryKeys = columns.stream()
                .filter(ColumnDefinition::primaryKey)
                .map(column -> targetSide ? column.targetColumnName() : column.sourceColumnName())
                .map(name -> "`" + name + "`")
                .toList();
        if (primaryKeys.isEmpty()) {
            throw new IllegalArgumentException("表 " + sourceTableName + " 缺少主键，无法使用 JDBC upsert 实时同步。");
        }
        return ",\n  PRIMARY KEY (" + String.join(", ", primaryKeys) + ") NOT ENFORCED";
    }
}
