package com.rongzer.flink.job.meta;

import java.util.Locale;

/**
 * Maps MySQL column metadata to Flink SQL column type strings.
 */
public final class FlinkTypeMapper {

    private FlinkTypeMapper() {
    }

    public static String toFlinkType(ColumnDefinition columnDefinition) {
        String dataType = normalizedDataType(columnDefinition);
        return switch (dataType) {
            case "tinyint" -> isTinyintOne(columnDefinition) ? "BOOLEAN" : (isUnsigned(columnDefinition) ? "SMALLINT" : "TINYINT");
            case "smallint" -> isUnsigned(columnDefinition) ? "INT" : "SMALLINT";
            case "bit" -> isBitOne(columnDefinition) ? "BOOLEAN" : "BYTES";
            case "mediumint" -> "INT";
            case "int", "integer" -> isUnsigned(columnDefinition) ? "BIGINT" : "INT";
            case "bigint" -> isUnsigned(columnDefinition) ? "DECIMAL(20, 0)" : "BIGINT";
            case "float" -> "FLOAT";
            case "double" -> "DOUBLE";
            case "decimal", "numeric" -> decimalType(columnDefinition);
            case "date" -> "DATE";
            case "time" -> timeType(columnDefinition);
            case "datetime", "timestamp" -> timestampType(columnDefinition);
            case "year" -> "INT";
            case "char", "varchar" -> "STRING";
            case "tinytext", "text", "mediumtext", "longtext", "json", "enum", "set" -> "STRING";
            case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob" -> "BYTES";
            default -> throw new IllegalArgumentException("鏆備笉鏀寔鐨?MySQL 瀛楁绫诲瀷: " + columnDefinition.columnType());
        };
    }

    private static String normalizedDataType(ColumnDefinition columnDefinition) {
        if (columnDefinition.dataType() == null || columnDefinition.dataType().isBlank()) {
            throw new IllegalArgumentException("MySQL DATA_TYPE 涓嶈兘涓虹┖锛屽垪: " + columnDefinition.sourceColumnName());
        }
        return columnDefinition.dataType().toLowerCase(Locale.ROOT);
    }

    private static boolean isTinyintOne(ColumnDefinition columnDefinition) {
        return "tinyint(1)".equalsIgnoreCase(normalizedColumnType(columnDefinition));
    }

    private static boolean isBitOne(ColumnDefinition columnDefinition) {
        String columnType = normalizedColumnType(columnDefinition);
        return "bit(1)".equals(columnType) || "bit".equals(columnType);
    }

    private static boolean isUnsigned(ColumnDefinition columnDefinition) {
        return normalizedColumnType(columnDefinition).contains("unsigned");
    }

    private static String normalizedColumnType(ColumnDefinition columnDefinition) {
        if (columnDefinition.columnType() == null || columnDefinition.columnType().isBlank()) {
            return "";
        }
        return columnDefinition.columnType().toLowerCase(Locale.ROOT);
    }

    private static String decimalType(ColumnDefinition columnDefinition) {
        Integer precision = columnDefinition.numericPrecision();
        Integer scale = columnDefinition.numericScale();
        if (precision == null || scale == null) {
            return "DECIMAL(38, 18)";
        }
        return "DECIMAL(" + precision + ", " + scale + ")";
    }

    private static String timeType(ColumnDefinition columnDefinition) {
        Integer precision = columnDefinition.datetimePrecision();
        return precision == null ? "TIME" : "TIME(" + Math.min(precision, 3) + ")";
    }

    private static String timestampType(ColumnDefinition columnDefinition) {
        Integer precision = columnDefinition.datetimePrecision();
        return precision == null ? "TIMESTAMP(3)" : "TIMESTAMP(" + Math.min(precision, 3) + ")";
    }
}
