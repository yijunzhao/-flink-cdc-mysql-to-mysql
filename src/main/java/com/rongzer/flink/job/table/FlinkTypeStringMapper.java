package com.rongzer.flink.job.table;

import com.rongzer.flink.job.meta.ColumnDefinition;
import com.rongzer.flink.job.meta.FlinkTypeMapper;

/**
 * Adapts the project type mapper to Schema.Builder string-based API.
 */
public final class FlinkTypeStringMapper {

    private FlinkTypeStringMapper() {
    }

    public static String toFlinkTypeString(ColumnDefinition column) {
        return FlinkTypeMapper.toFlinkType(column);
    }
}
