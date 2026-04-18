package com.rongzer.flink.job.meta;

import com.rongzer.flink.job.config.SyncJobConfig;
import com.rongzer.flink.job.config.SyncJobConfig.DbConfig;
import com.rongzer.flink.job.plan.SourceTableMeta;
import com.rongzer.flink.job.plan.SyncPlan;
import com.rongzer.flink.job.plan.SyncPlanBuilder;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * 负责读取 MySQL 元数据并组装同步表定义。
 *
 * <p>第三版重构后，该类聚焦在“元数据加载”本身：
 * <p>1. 从 information_schema 读取表、字段、主键信息
 * <p>2. 调用规则引擎生成最终同步计划
 * <p>3. 在目标端创建数据库和表
 *
 * <p>字段过滤、字段重命名、字段转换、行过滤等规则
 * 已经迁移到独立的 ColumnRuleEngine 中。
 */
public final class MysqlSchemaLoader {

    private final SyncPlanBuilder syncPlanBuilder;

    public MysqlSchemaLoader() {
        this(new SyncPlanBuilder());
    }

    public MysqlSchemaLoader(SyncPlanBuilder syncPlanBuilder) {
        this.syncPlanBuilder = syncPlanBuilder;
    }

    public SyncPlan loadSyncPlan(SyncJobConfig config) throws SQLException {
        List<String> candidateTables = loadTableNames(config.getSourceJdbcUrl(), config.getSource());
        List<SourceTableMeta> sourceTableMetas = new ArrayList<>();
        try (Connection connection = openConnection(config.getSourceJdbcUrl(), config.getSource())) {
            for (String tableName : candidateTables) {
                sourceTableMetas.add(loadSourceTableMeta(connection, config.getSource().database(), tableName));
            }
        }
        return syncPlanBuilder.build(config, candidateTables, sourceTableMetas);
    }

    /** 预创建默认 sink 数据库。 */
    public void ensureTargetDatabase(SyncJobConfig config) throws SQLException {
        String jdbcUrl = "jdbc:mysql://" + config.getSink().host() + ":" + config.getSink().port()
                + "/?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=" + config.getServerTimeZone();
        try (Connection connection = openConnection(jdbcUrl, config.getSink());
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE IF NOT EXISTS `" + config.getSink().database()
                    + "` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci");
        }
    }

    /** 自动创建目标库和目标表。 */
    public void ensureTargetTables(SyncJobConfig config, SyncPlan syncPlan) throws SQLException {
        ensureTargetDatabases(config, syncPlan);
        for (TableDefinition tableDefinition : syncPlan.tables()) {
            try (Connection connection = openConnection(
                    buildTargetJdbcUrl(config, tableDefinition.targetDatabaseName()), config.getSink());
                 Statement statement = connection.createStatement()) {
                statement.execute(tableDefinition.mysqlCreateTableSql());
            }
        }
    }

    private void ensureTargetDatabases(SyncJobConfig config, SyncPlan syncPlan) throws SQLException {
        String jdbcUrl = "jdbc:mysql://" + config.getSink().host() + ":" + config.getSink().port()
                + "/?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=" + config.getServerTimeZone();
        try (Connection connection = openConnection(jdbcUrl, config.getSink());
             Statement statement = connection.createStatement()) {
            for (String databaseName : syncPlan.targetDatabases()) {
                statement.execute("CREATE DATABASE IF NOT EXISTS `" + databaseName
                        + "` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci");
            }
        }
    }

    private List<String> loadTableNames(String jdbcUrl, DbConfig dbConfig) throws SQLException {
        String sql = """
                SELECT TABLE_NAME
                FROM information_schema.TABLES
                WHERE TABLE_SCHEMA = ?
                  AND TABLE_TYPE = 'BASE TABLE'
                ORDER BY TABLE_NAME
                """;
        try (Connection connection = openConnection(jdbcUrl, dbConfig);
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, dbConfig.database());
            try (ResultSet resultSet = statement.executeQuery()) {
                List<String> tables = new ArrayList<>();
                while (resultSet.next()) {
                    tables.add(resultSet.getString("TABLE_NAME"));
                }
                return tables;
            }
        }
    }

    private SourceTableMeta loadSourceTableMeta(
            Connection connection,
            String databaseName,
            String tableName) throws SQLException {
        Set<String> primaryKeys = loadPrimaryKeys(connection, databaseName, tableName);
        List<ColumnDefinition> sourceColumns = loadColumns(connection, databaseName, tableName, primaryKeys);
        return new SourceTableMeta(databaseName, tableName, sourceColumns);
    }

    private Set<String> loadPrimaryKeys(Connection connection, String databaseName, String tableName) throws SQLException {
        String sql = """
                SELECT COLUMN_NAME
                FROM information_schema.KEY_COLUMN_USAGE
                WHERE TABLE_SCHEMA = ?
                  AND TABLE_NAME = ?
                  AND CONSTRAINT_NAME = 'PRIMARY'
                ORDER BY ORDINAL_POSITION
                """;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, databaseName);
            statement.setString(2, tableName);
            try (ResultSet resultSet = statement.executeQuery()) {
                Set<String> primaryKeys = new LinkedHashSet<>();
                while (resultSet.next()) {
                    primaryKeys.add(resultSet.getString("COLUMN_NAME"));
                }
                return primaryKeys;
            }
        }
    }

    private List<ColumnDefinition> loadColumns(
            Connection connection,
            String databaseName,
            String tableName,
            Set<String> primaryKeys) throws SQLException {
        String sql = """
                SELECT COLUMN_NAME,
                       DATA_TYPE,
                       COLUMN_TYPE,
                       NUMERIC_PRECISION,
                       NUMERIC_SCALE,
                       DATETIME_PRECISION,
                       IS_NULLABLE,
                       COLUMN_DEFAULT,
                       COLUMN_COMMENT
                FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA = ?
                  AND TABLE_NAME = ?
                ORDER BY ORDINAL_POSITION
                """;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, databaseName);
            statement.setString(2, tableName);
            try (ResultSet resultSet = statement.executeQuery()) {
                List<ColumnDefinition> columns = new ArrayList<>();
                while (resultSet.next()) {
                    String columnName = resultSet.getString("COLUMN_NAME");
                    columns.add(new ColumnDefinition(
                            columnName,
                            columnName,
                            null,
                            resultSet.getString("DATA_TYPE"),
                            resultSet.getString("COLUMN_TYPE"),
                            getNullableInt(resultSet, "NUMERIC_PRECISION"),
                            getNullableInt(resultSet, "NUMERIC_SCALE"),
                            getNullableInt(resultSet, "DATETIME_PRECISION"),
                            "YES".equalsIgnoreCase(resultSet.getString("IS_NULLABLE")),
                            resultSet.getString("COLUMN_DEFAULT"),
                            resultSet.getString("COLUMN_COMMENT"),
                            primaryKeys.contains(columnName)));
                }
                return columns;
            }
        }
    }

    private Integer getNullableInt(ResultSet resultSet, String field) throws SQLException {
        int value = resultSet.getInt(field);
        return resultSet.wasNull() ? null : value;
    }

    private Connection openConnection(String jdbcUrl, DbConfig dbConfig) throws SQLException {
        return DriverManager.getConnection(jdbcUrl, dbConfig.username(), dbConfig.password());
    }

    private String buildTargetJdbcUrl(SyncJobConfig config, String databaseName) {
        return "jdbc:mysql://" + config.getSink().host() + ":" + config.getSink().port() + "/" + databaseName
                + "?useSSL=false&allowPublicKeyRetrieval=true&rewriteBatchedStatements=true&serverTimezone=" + config.getServerTimeZone();
    }
}
