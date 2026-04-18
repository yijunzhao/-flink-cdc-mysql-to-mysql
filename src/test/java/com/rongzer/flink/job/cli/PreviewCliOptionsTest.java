package com.rongzer.flink.job.cli;

import com.rongzer.flink.job.config.SyncJobConfig;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PreviewCliOptionsTest {

    @Test
    void shouldParsePreviewPlanCommandAndOverrides() {
        PreviewCliOptions options = PreviewCliOptions.parse(new String[]{
                "preview-plan",
                "--config=/tmp/mysql-sync.properties",
                "--stdout=true",
                "--stdout-format=markdown",
                "--export-formats=json,markdown",
                "--output=/tmp/sync-plan"
        });

        assertTrue(options.previewCommand());
        assertEquals(true, options.stdout().orElseThrow());
        assertEquals(SyncJobConfig.PreviewFormat.MARKDOWN, options.stdoutFormat().orElseThrow());
        assertEquals(List.of(SyncJobConfig.PreviewFormat.JSON, SyncJobConfig.PreviewFormat.MARKDOWN),
                options.exportFormats().orElseThrow());
        assertEquals("/tmp/sync-plan", options.outputFile().orElseThrow());
    }

    @Test
    void shouldTreatFormatAsShortcutForStdoutAndExportFormats() {
        PreviewCliOptions options = PreviewCliOptions.parse(new String[]{
                "preview-plan",
                "--format=json,markdown"
        });

        assertTrue(options.previewCommand());
        assertEquals(SyncJobConfig.PreviewFormat.JSON, options.stdoutFormat().orElseThrow());
        assertEquals(List.of(SyncJobConfig.PreviewFormat.JSON, SyncJobConfig.PreviewFormat.MARKDOWN),
                options.exportFormats().orElseThrow());
    }
}
