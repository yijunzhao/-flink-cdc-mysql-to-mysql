package com.rongzer.flink.job.meta;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class FlinkTypeMapperTest {

    @Test
    void shouldMapUnsignedIntToBigint() {
        ColumnDefinition column = column("int", "int unsigned");
        assertEquals("BIGINT", FlinkTypeMapper.toFlinkType(column));
    }

    @Test
    void shouldMapUnsignedBigintToDecimal() {
        ColumnDefinition column = column("bigint", "bigint unsigned");
        assertEquals("DECIMAL(20, 0)", FlinkTypeMapper.toFlinkType(column));
    }

    @Test
    void shouldKeepStringMapperConsistentWithMainMapper() {
        ColumnDefinition column = column("varchar", "varchar(64)");
        assertEquals(
                FlinkTypeMapper.toFlinkType(column),
                com.rongzer.flink.job.table.FlinkTypeStringMapper.toFlinkTypeString(column));
    }

    private ColumnDefinition column(String dataType, String columnType) {
        return new ColumnDefinition(
                "col",
                "col",
                null,
                dataType,
                columnType,
                null,
                null,
                null,
                true,
                null,
                null,
                false);
    }
}
