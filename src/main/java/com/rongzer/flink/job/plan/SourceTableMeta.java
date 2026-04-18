package com.rongzer.flink.job.plan;

import com.rongzer.flink.job.meta.ColumnDefinition;

import java.util.List;

/**
 * 源表原始元数据。
 *
 * <p>只表达“从源库读取到的结构事实”，不掺杂任何同步规则。
 */
public record SourceTableMeta(
        String databaseName,
        String tableName,
        List<ColumnDefinition> columns) {
}
