package com.rongzer.flink.job.plan;

import com.rongzer.flink.job.config.SyncJobConfig.PreviewFormat;
import com.rongzer.flink.job.meta.ColumnDefinition;
import com.rongzer.flink.job.meta.TableDefinition;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

class SyncPlanPreviewerTest {

    @Test
    void shouldRenderReadableTextPreviewContent() {
        SyncPlan syncPlan = samplePlan();

        String preview = new SyncPlanPreviewer().render(syncPlan, PreviewFormat.TEXT);

        assertTrue(preview.contains("source_db.users -> target_db.dim_users"));
        assertTrue(preview.contains("rowFilter=status = 1"));
        assertTrue(preview.contains("username -> user_name"));
        assertTrue(preview.contains("mobile -> mobile"));
        assertTrue(preview.contains("transform=CONCAT"));
    }

    @Test
    void shouldRenderJsonPreviewContent() {
        SyncPlan syncPlan = samplePlan();

        String preview = new SyncPlanPreviewer().render(syncPlan, PreviewFormat.JSON);

        assertTrue(preview.contains("\"tableCount\": 1"));
        assertTrue(preview.contains("\"sourceDatabase\": \"source_db\""));
        assertTrue(preview.contains("\"targetTable\": \"dim_users\""));
        assertTrue(preview.contains("\"rowFilter\": \"status = 1\""));
        assertTrue(preview.contains("\"sourceColumn\": \"username\""));
        assertTrue(preview.contains("\"targetColumn\": \"user_name\""));
        assertTrue(preview.contains("\"transformExpression\": \"CONCAT"));
    }

    @Test
    void shouldRenderMarkdownPreviewContent() {
        SyncPlan syncPlan = samplePlan();

        String preview = new SyncPlanPreviewer().render(syncPlan, PreviewFormat.MARKDOWN);

        assertTrue(preview.contains("# 同步计划预览"));
        assertTrue(preview.contains("## 1. source_db.users -> target_db.dim_users"));
        assertTrue(preview.contains("| 源字段 | 目标字段 | 主键 | 可空 | 类型 | 转换表达式 |"));
        assertTrue(preview.contains("| username | user_name | 否 | 是 | varchar(64) | 无 |"));
        assertTrue(preview.contains("status = 1"));
    }

    private SyncPlan samplePlan() {
        return new SyncPlan(List.of(
                new TableDefinition(
                        "source_db",
                        "users",
                        "target_db",
                        "dim_users",
                        List.of(
                                new ColumnDefinition("id", "id", null, "bigint", "bigint", null, null, null, false, null, null, true),
                                new ColumnDefinition("username", "user_name", null, "varchar", "varchar(64)", null, null, null, true, null, null, false),
                                new ColumnDefinition("mobile", "mobile", "CONCAT(SUBSTRING(${col},1,3),'****',SUBSTRING(${col},8,4))", "varchar", "varchar(32)", null, null, null, true, null, null, false)
                        ),
                        "status = 1")));
    }
}
