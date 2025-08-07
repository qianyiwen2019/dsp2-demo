package com.dsp.sinker;

import com.dsp.common.config.SinkerConfig;
import com.dsp.common.data.ColValue;
import com.dsp.common.data.DdlData;
import com.dsp.common.data.DataItem;
import com.dsp.common.data.DmlData;
import com.dsp.common.meta.DbType;
import com.dsp.common.schema.MysqlTbMetaManager;
import com.dsp.common.schema.TbMeta;
import com.dsp.sinker.converter.SqlUtils;
import com.alibaba.otter.canal.protocol.CanalEntry;

import lombok.Data;
import lombok.extern.slf4j.Slf4j;

import javax.sql.DataSource;
import java.sql.*;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
public class MysqlDataWriteSinker extends Sinker {
    private MysqlTbMetaManager metaManager;

    private SinkerConfig.MysqlSync mysqlSync;
    private Connection connection;
    private volatile boolean initialized = false;
    private final AtomicLong totalSinked = new AtomicLong(0);
    private final AtomicLong insertSinked = new AtomicLong(0);
    private final AtomicLong updateSinked = new AtomicLong(0);
    private final AtomicLong deleteSinked = new AtomicLong(0);

    public MysqlDataWriteSinker(SinkerConfig.MysqlSync mysqlSync, MysqlTbMetaManager metaManager) {
        this.mysqlSync = mysqlSync;
        this.metaManager = metaManager;
        // 不在构造函数中初始化，而是在 init() 方法中初始化
    }

    /**
     * 初始化MySQL连接池
     */
    @Override
    public void init() {
        if (initialized) {
            log.warn("MysqlDataSinker already initialized");
            return;
        }

        try {
            // 构建JDBC URL
            String jdbcUrl = String.format(
                    "jdbc:mysql://%s:%d?useSSL=false&serverTimezone=UTC&allowPublicKeyRetrieval=true&allowMultiQueries=true",
                                    mysqlSync.getConnInfo().getHost(),
                    mysqlSync.getConnInfo().getPort());

            log.info("Initializing MySQL connection to: {}", jdbcUrl);

            // 创建连接
            connection = DriverManager.getConnection(
                    jdbcUrl,
                    mysqlSync.getConnInfo().getUsername(),
                    mysqlSync.getConnInfo().getPassword());

            // 设置连接属性
            connection.setAutoCommit(false);
            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);

            // 如果配置了禁用外键检查
            if (mysqlSync.isDisableForeignKeyChecks()) {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("SET FOREIGN_KEY_CHECKS = 0");
                    log.info("Foreign key checks disabled");
                }
            }

            // 验证 metaManager 是否已传入
            if (metaManager == null) {
                throw new RuntimeException("MysqlTbMetaManager must be provided to MysqlDataSinker");
            }

            initialized = true;
            log.info("MysqlDataSinker initialized successfully");

        } catch (Exception e) {
            log.error("Failed to initialize MysqlDataSinker: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to initialize MysqlDataSinker", e);
        }
    }

    /**
     * 将数据写入目标库
     * 
     * @param entries DataItem列表
     */
    @Override
    public void sink(List<DataItem> entries) {
        log.debug("sink not implemented in MysqlDataSinker, received {} entries", entries.size());
    }

    /**
     * 关闭连接
     */
    public void close() {
        if (connection != null) {
            try {
                connection.close();
                log.info("MysqlDataSinker connection closed");
            } catch (SQLException e) {
                log.error("Error closing connection: {}", e.getMessage(), e);
            }
        }
    }


    /**
     * 处理DDL操作
     */
    @Override
    public void sinkDdl(List<DdlData> entries) {
        log.debug("DDL operation not implemented in MysqlDataSinker, received {} entries", entries.size());
    }

    /**
     * 处理DML操作
     */
    @Override
    public void sinkDml(List<DmlData> entries) {
        if (!initialized) {
            log.error("MysqlDataSinker not initialized");
            return;
        }

        try {
            log.debug("Sinking {} entries", entries.size());

            // 收集所有SQL操作
            List<SqlOperation> sqlOperations = new ArrayList<>();

            for (DmlData rowData : entries) {
                // 将RowData转换为SQL操作
                collectSqlOperationsFromRowData(rowData, sqlOperations);
            }

            // 批量执行所有SQL操作
            executeBatchSqlOperations(sqlOperations);

            totalSinked.incrementAndGet();

        } catch (Exception e) {
            log.error("Error sinking data: {}", e.getMessage(), e);
        }
    }

    /**
     * 检查是否已初始化
     */
    @Override
    public boolean isInitialized() {
        return initialized;
    }

    /**
     * 获取统计信息
     */
    @Override
    public Sinker.SinkStats getStats() {
        return new Sinker.SinkStats(
                totalSinked.get(),
                insertSinked.get(),
                updateSinked.get(),
                deleteSinked.get());
    }

    /**
     * SQL操作类型
     */
    private enum SqlType {
        INSERT, UPDATE, DELETE
    }

    /**
     * SQL操作封装类
     */
    @Data
    private static class SqlOperation {
        private final String database;
        private final String table;
        private final String sql;
        private final List<Object> parameters;

        public SqlOperation(String database, String table, String sql, List<Object> parameters) {
            this.database = database;
            this.table = table;
            this.sql = sql;
            this.parameters = parameters;
        }
    }

    /**
     * 批量执行SQL操作
     */
    private void executeBatchSqlOperations(List<SqlOperation> sqlOperations) throws SQLException {
        if (sqlOperations.isEmpty()) {
            return;
        }

        log.debug("Executing {} SQL operations using multi query with PreparedStatement", sqlOperations.size());

        try {
            // 构建完整的 multi query SQL 字符串
            StringBuilder multiQuerySql = new StringBuilder();
            List<Object> allParameters = new ArrayList<>();
            
            for (int i = 0; i < sqlOperations.size(); i++) {
                SqlOperation operation = sqlOperations.get(i);
                
                // 直接添加 SQL，保持参数占位符
                multiQuerySql.append(operation.getSql());
                
                // 添加所有参数到统一列表
                allParameters.addAll(operation.getParameters());
                
                // 如果不是最后一个 SQL，添加分号分隔符
                if (i < sqlOperations.size() - 1) {
                    multiQuerySql.append("; ");
                }
            }

            // 使用 PreparedStatement 执行 multi query
            try (PreparedStatement pstmt = connection.prepareStatement(multiQuerySql.toString())) {
                // 设置所有参数
                int paramIndex = 1;
                for (Object param : allParameters) {
                    if (param == null) {
                        pstmt.setNull(paramIndex++, Types.NULL);
                    } else {
                        pstmt.setObject(paramIndex++, param);
                    }
                }

                // 执行 multi query
                boolean hasResults = pstmt.execute();
                
                // 处理所有结果集（如果有的话）
                int resultCount = 0;
                do {
                    if (hasResults) {
                        try (ResultSet rs = pstmt.getResultSet()) {
                            // 这里可以处理结果集，但通常 DML 操作不返回结果
                            resultCount++;
                        }
                    }
                    hasResults = pstmt.getMoreResults();
                } while (hasResults);
                
                log.debug("Multi query executed successfully with {} result sets", resultCount);
            }

            connection.commit();
            log.debug("Successfully executed {} SQL operations using multi query with PreparedStatement", sqlOperations.size());

        } catch (SQLException e) {
            connection.rollback();
            log.error("Failed to execute multi query: {}", e.getMessage());
            throw e;
        }
    }

    /**
     * 从RowData收集SQL操作
     */
    private void collectSqlOperationsFromRowData(DmlData rowData, List<SqlOperation> sqlOperations) {
        String database = rowData.getSchema();
        String table = rowData.getTb();

        // 构建SQL语句
        String sql;
        List<Object> parameters = new ArrayList<>();
        Object param = null;

        switch (rowData.getDmlType()) {
            case INSERT:
                sql = buildInsertSqlFromRowData(database, table, rowData);
                // 添加after值的参数
                if (rowData.getAfter() != null) {
                    for (ColValue value : rowData.getAfter().values()) {
                        if (!value.isNull() && (value.getValue() instanceof String)) {
                                    param = SqlUtils.stringToSqlValue((String) value.getValue(),
                                    value.getSqlType(),
                                    true,
                                    false);
                            parameters.add(param);
                        } else {
                            parameters.add(null);
                        }
                    }
                }
                break;
            case UPDATE:
                sql = buildUpdateSqlFromRowData(database, table, rowData);
                // 添加after值的参数（SET子句）
                if (rowData.getAfter() != null) {
                    for (ColValue value : rowData.getAfter().values()) {
                        if (!value.isNull() && (value.getValue() instanceof String)) {
                            param = SqlUtils.stringToSqlValue((String) value.getValue(),
                                    value.getSqlType(),
                                    true,
                                    false);
                            parameters.add(param);
                        } else {
                            parameters.add(null);
                        }
                    }
                }
                // 添加主键值的参数（WHERE子句）
                addPrimaryKeyParameters(database, table, rowData, parameters);
                break;
            case DELETE:
                sql = buildDeleteSqlFromRowData(database, table, rowData);
                // 添加主键值的参数（WHERE子句）
                addPrimaryKeyParameters(database, table, rowData, parameters);
                break;
            default:
                return;
        }

        sqlOperations.add(new SqlOperation(database, table, sql, parameters));
    }

    /**
     * 从RowData构建INSERT SQL语句
     */
    private String buildInsertSqlFromRowData(String database, String table, DmlData rowData) {
        StringBuilder sql = new StringBuilder();
        if (mysqlSync.isReplace()) {
            sql.append("REPLACE ");
        } else {
            sql.append("INSERT ");
        }

        sql.append("INTO `").append(database).append("`.`").append(table).append("` (");

        if (rowData.getAfter() != null) {
            List<String> columns = new ArrayList<>();
            List<String> placeholders = new ArrayList<>();

            for (String columnName : rowData.getAfter().keySet()) {
                columns.add("`" + columnName + "`");
                placeholders.add("?");
            }

            sql.append(String.join(", ", columns));
            sql.append(") VALUES (");
            sql.append(String.join(", ", placeholders));
            sql.append(")");
        }

        return sql.toString();
    }

    /**
     * 从RowData构建UPDATE SQL语句
     */
    private String buildUpdateSqlFromRowData(String database, String table, DmlData rowData) {
        StringBuilder sql = new StringBuilder();
        sql.append("UPDATE `").append(database).append("`.`").append(table).append("` SET ");

        List<String> setClauses = new ArrayList<>();
        List<String> whereClauses = new ArrayList<>();

        // 构建SET子句
        if (rowData.getAfter() != null) {
            for (String columnName : rowData.getAfter().keySet()) {
                setClauses.add("`" + columnName + "` = ?");
            }
        }

        // 构建WHERE子句 - 使用主键列
        try {
            TbMeta tbMeta = metaManager.getTbMeta(database, table);
            if (tbMeta != null && tbMeta.getIdCols() != null && !tbMeta.getIdCols().isEmpty()) {
                // 使用主键列作为WHERE条件
                for (String idCol : tbMeta.getIdCols()) {
                    if (rowData.getBefore() != null && rowData.getBefore().containsKey(idCol)) {
                        whereClauses.add("`" + idCol + "` = ?");
                    }
                }
            } else {
                // 如果没有主键信息，回退到使用所有before列
                if (rowData.getBefore() != null) {
                    for (String columnName : rowData.getBefore().keySet()) {
                        whereClauses.add("`" + columnName + "` = ?");
                    }
                }
            }
        } catch (Exception e) {
            log.warn("Failed to get table metadata for {}.{}, using fallback WHERE clause: {}",
                    database, table, e.getMessage());
            // 回退到使用所有before列
            if (rowData.getBefore() != null) {
                for (String columnName : rowData.getBefore().keySet()) {
                    whereClauses.add("`" + columnName + "` = ?");
                }
            }
        }

        sql.append(String.join(", ", setClauses));
        sql.append(" WHERE ");
        sql.append(String.join(" AND ", whereClauses));

        return sql.toString();
    }

    /**
     * 从RowData构建DELETE SQL语句
     */
    private String buildDeleteSqlFromRowData(String database, String table, DmlData rowData) {
        StringBuilder sql = new StringBuilder();
        sql.append("DELETE FROM `").append(database).append("`.`").append(table).append("` WHERE ");

        List<String> whereClauses = new ArrayList<>();

        // 构建WHERE子句 - 使用主键列
        try {
            TbMeta tbMeta = metaManager.getTbMeta(database, table);
            if (tbMeta != null && tbMeta.getIdCols() != null && !tbMeta.getIdCols().isEmpty()) {
                // 使用主键列作为WHERE条件
                for (String idCol : tbMeta.getIdCols()) {
                    if (rowData.getBefore() != null && rowData.getBefore().containsKey(idCol)) {
                        whereClauses.add("`" + idCol + "` = ?");
                    }
                }
            } else {
                // 如果没有主键信息，回退到使用所有before列
                if (rowData.getBefore() != null) {
                    for (String columnName : rowData.getBefore().keySet()) {
                        whereClauses.add("`" + columnName + "` = ?");
                    }
                }
            }
        } catch (Exception e) {
            log.warn("Failed to get table metadata for {}.{}, using fallback WHERE clause: {}",
                    database, table, e.getMessage());
            // 回退到使用所有before列
            if (rowData.getBefore() != null) {
                for (String columnName : rowData.getBefore().keySet()) {
                    whereClauses.add("`" + columnName + "` = ?");
                }
            }
        }

        sql.append(String.join(" AND ", whereClauses));
        return sql.toString();
    }

    /**
     * 添加主键参数到参数列表
     */
    private void addPrimaryKeyParameters(String database, String table, DmlData rowData, List<Object> parameters) {
        try {
            TbMeta tbMeta = metaManager.getTbMeta(database, table);
            if (tbMeta != null && tbMeta.getIdCols() != null && !tbMeta.getIdCols().isEmpty()) {
                // 使用主键列的值
                for (String idCol : tbMeta.getIdCols()) {
                    if (rowData.getBefore() != null && rowData.getBefore().containsKey(idCol)) {
                        ColValue value = rowData.getBefore().get(idCol);
                        if (!value.isNull() && (value.getValue() instanceof String)) {
                            Object param = SqlUtils.stringToSqlValue((String) value.getValue(),
                                    value.getSqlType(),
                                    true,
                                    false);
                            parameters.add(param);
                        } else {
                            parameters.add(null);
                        }
                    }
                }
            } else {
                // 如果没有主键信息，回退到使用所有before列的值
                if (rowData.getBefore() != null) {
                    for (ColValue value : rowData.getBefore().values()) {
                        if (!value.isNull() && (value.getValue() instanceof String)) {
                            Object param = SqlUtils.stringToSqlValue((String) value.getValue(),
                                    value.getSqlType(),
                                    true,
                                    false);
                            parameters.add(param);
                        } else {
                            parameters.add(null);
                        }
                    }
                }
            }
        } catch (Exception e) {
            log.warn("Failed to get table metadata for {}.{}, using fallback parameters: {}",
                    database, table, e.getMessage());
            // 回退到使用所有before列的值
            if (rowData.getBefore() != null) {
                for (Object value : rowData.getBefore().values()) {
                    if (value instanceof ColValue) {
                        parameters.add(((ColValue) value).getValue());
                    } else {
                        parameters.add(value);
                    }
                }
            }
        }
    }

    /**
     * 简单的 DataSource 实现
     */
    private static class SimpleDataSource implements DataSource {
        private final String url;
        private final String username;
        private final String password;

        public SimpleDataSource(String url, String username, String password) {
            this.url = url;
            this.username = username;
            this.password = password;
        }

        @Override
        public Connection getConnection() throws SQLException {
            return DriverManager.getConnection(url, username, password);
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return DriverManager.getConnection(url, username, password);
        }

        @Override
        public <T> T unwrap(Class<T> iface) throws SQLException {
            throw new SQLException("Unwrap not supported");
        }

        @Override
        public boolean isWrapperFor(Class<?> iface) throws SQLException {
            return false;
        }

        @Override
        public java.io.PrintWriter getLogWriter() throws SQLException {
            return null;
        }

        @Override
        public void setLogWriter(java.io.PrintWriter out) throws SQLException {
        }

        @Override
        public void setLoginTimeout(int seconds) throws SQLException {
        }

        @Override
        public int getLoginTimeout() throws SQLException {
            return 0;
        }

        @Override
        public java.util.logging.Logger getParentLogger() throws java.sql.SQLFeatureNotSupportedException {
            throw new java.sql.SQLFeatureNotSupportedException("Parent logger not supported");
        }
    }
}
