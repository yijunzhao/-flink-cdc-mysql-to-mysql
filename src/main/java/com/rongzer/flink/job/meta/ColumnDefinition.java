package com.rongzer.flink.job.meta;

/**
 * 单个字段的元数据定义。
 *
 * <p>该定义同时保留：
 * <p>- 源字段名：用于读取 CDC 源表
 * <p>- 目标字段名：用于生成目标表和目标写入列
 * <p>- 转换表达式：用于在 SELECT 投影阶段做脱敏或值转换
 */
public record ColumnDefinition(
        String sourceColumnName,
        String targetColumnName,
        String transformExpression,
        String dataType,
        String columnType,
        Integer numericPrecision,
        Integer numericScale,
        Integer datetimePrecision,
        boolean nullable,
        String defaultValue,
        String columnComment,
        boolean primaryKey) {

    /** 生成源端 Flink 表字段定义。 */
    public String flinkSourceColumnSql() {
        StringBuilder builder = new StringBuilder();
        builder.append("  `").append(sourceColumnName).append("` ").append(FlinkTypeMapper.toFlinkType(this));
        if (!nullable) {
            builder.append(" NOT NULL");
        }
        return builder.toString();
    }

    /** 生成目标端 Flink 表字段定义。 */
    public String flinkSinkColumnSql() {
        StringBuilder builder = new StringBuilder();
        builder.append("  `").append(targetColumnName).append("` ").append(FlinkTypeMapper.toFlinkType(this));
        if (!nullable) {
            builder.append(" NOT NULL");
        }
        return builder.toString();
    }

    /**
     * 生成目标端 MySQL 建表语句中的字段定义片段。
     *
     * <p>如果只是重命名字段，则沿用源字段类型定义。
     * <p>如果做了值转换，默认仍沿用原始字段类型，适用于常见脱敏和同类型转换场景。
     */
    public String mysqlColumnSql() {
        StringBuilder builder = new StringBuilder();
        builder.append("  `").append(targetColumnName).append("` ").append(columnType);
        if (!nullable) {
            builder.append(" NOT NULL");
        }
        if (defaultValue != null) {
            if (isCurrentTimestamp(defaultValue)) {
                builder.append(" DEFAULT ").append(defaultValue);
            } else if (isNumericType(dataType)) {
                builder.append(" DEFAULT ").append(defaultValue);
            } else {
                builder.append(" DEFAULT '").append(defaultValue.replace("'", "''")).append("'");
            }
        }
        if (columnComment != null && !columnComment.isBlank()) {
            builder.append(" COMMENT '").append(columnComment.replace("'", "''")).append("'");
        }
        return builder.toString();
    }

    private static boolean isCurrentTimestamp(String value) {
        return "CURRENT_TIMESTAMP".equalsIgnoreCase(value)
                || "CURRENT_TIMESTAMP()".equalsIgnoreCase(value)
                || value.toUpperCase().startsWith("CURRENT_TIMESTAMP");
    }

    private static boolean isNumericType(String dataType) {
        if (dataType == null) {
            return false;
        }
        String lowerDataType = dataType.toLowerCase();
        return lowerDataType.equals("tinyint")
                || lowerDataType.equals("smallint")
                || lowerDataType.equals("mediumint")
                || lowerDataType.equals("int")
                || lowerDataType.equals("integer")
                || lowerDataType.equals("bigint")
                || lowerDataType.equals("float")
                || lowerDataType.equals("double")
                || lowerDataType.equals("decimal")
                || lowerDataType.equals("numeric")
                || lowerDataType.equals("bit")
                || lowerDataType.equals("year");
    }

    /**
     * 生成 INSERT INTO ... SELECT ... 中的投影表达式。
     *
     * <p>支持两种情况：
     * <p>1. 仅重命名字段：`source_col AS target_col`
     * <p>2. 字段转换/脱敏：`表达式 AS target_col`
     *
     * <p>转换表达式中支持使用 `${col}` 占位符引用当前源字段。
     */
    public String flinkSelectProjectionSql() {
        return projectionExpressionSql() + " AS `" + targetColumnName + "`";
    }

    /** 返回不带别名的投影表达式，供 Table API 进一步包装为 Expression。 */
    public String projectionExpressionSql() {
        String sourceRef = "`" + sourceColumnName + "`";
        return hasTransformExpression()
                ? transformExpression.replace("${col}", sourceRef)
                : sourceRef;
    }

    /** 返回当前字段是否配置了值转换表达式。 */
    public boolean hasTransformExpression() {
        return transformExpression != null && !transformExpression.trim().isEmpty();
    }
}
