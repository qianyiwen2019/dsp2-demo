package com.dsp.common.schema;

import com.dsp.common.data.DdlData;
import com.dsp.common.data.DdlType;
import com.dsp.common.meta.DbType;

import javax.sql.DataSource;
import java.sql.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.concurrent.atomic.AtomicBoolean;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class MysqlTbMetaManager extends TbMetaManager {

    private final DataSource dataSource;
    private final DbType dbType;
    private final Map<String, TbMeta> tbMetaCache;
    private final Map<String, List<ColMeta>> columnMetaCache;

    // Thread safety components
    private final ReadWriteLock cacheLock = new ReentrantReadWriteLock();
    private final AtomicBoolean isClosed = new AtomicBoolean(false);

    /**
     * Constructor for MySQL compatible databases
     * 
     * @param dataSource The database connection pool
     * @param dbType The database type
     * @throws Exception if initialization fails
     */
    public MysqlTbMetaManager(DataSource dataSource, DbType dbType) throws Exception {
        this.dataSource = dataSource;
        this.dbType = dbType;
        this.tbMetaCache = new ConcurrentHashMap<>();
        this.columnMetaCache = new ConcurrentHashMap<>();
        
        // Test connection
        try (Connection conn = dataSource.getConnection()) {
            log.info("MysqlTbMetaManager initialized successfully for database type: {}", dbType);
        }
    }

    /**
     * Constructor for MySQL databases
     * 
     * @param dataSource The database connection pool
     * @throws Exception if initialization fails
     */
    public MysqlTbMetaManager(DataSource dataSource) throws Exception {
        this(dataSource, DbType.MYSQL);
    }

    /**
     * Close the meta manager and release resources
     */
    public void close() {
        if (isClosed.compareAndSet(false, true)) {
            cacheLock.writeLock().lock();
            try {
                tbMetaCache.clear();
                columnMetaCache.clear();
                log.info("MysqlTbMetaManager closed");
            } finally {
                cacheLock.writeLock().unlock();
            }
        }
    }

    /**
     * Invalidate cache for a specific table
     * 
     * @param schema The database schema
     * @param tb The table name
     */
    @Override
    public void invalidateCache(String schema, String tb) {
        if (isClosed.get()) {
            log.warn("MysqlTbMetaManager is closed, cannot invalidate cache for {}.{}", schema, tb);
            return;
        }

        cacheLock.writeLock().lock();
        try {
            String cacheKey = getCacheKey(schema, tb);
            tbMetaCache.remove(cacheKey);
            columnMetaCache.remove(cacheKey);
            log.debug("Cache invalidated for table: {}.{}", schema, tb);
        } finally {
            cacheLock.writeLock().unlock();
        }
    }

    /**
     * Invalidate cache based on DDL data
     * 
     * @param ddlData The DDL data that affects table structure
     */
    @Override
    public void invalidateCacheByDdlData(DdlData ddlData) {
        if (isClosed.get()) {
            log.warn("MysqlTbMetaManager is closed, cannot invalidate cache by DDL data");
            return;
        }

        if (ddlData == null || ddlData.getDdlType() == null) {
            return;
        }

        cacheLock.writeLock().lock();
        try {
            DdlType ddlType = ddlData.getDdlType();
            String schema = ddlData.getDefaultSchema();

            switch (ddlType) {
                case CREATE_TABLE:
                case DROP_TABLE:
                case ALTER_TABLE:
                case RENAME_TABLE:
                case TRUNCATE_TABLE:
                    // Invalidate all tables in the schema for these operations
                    invalidateSchemaCacheInternal(schema);
                    break;
                case CREATE_DATABASE:
                case DROP_DATABASE:
                case ALTER_DATABASE:
                    // Invalidate all cache for database operations
                    tbMetaCache.clear();
                    columnMetaCache.clear();
                    log.info("All cache cleared due to database DDL operation: {}", ddlType);
                    break;
                default:
                    // For other DDL types, invalidate schema cache
                    invalidateSchemaCacheInternal(schema);
                    break;
            }
        } finally {
            cacheLock.writeLock().unlock();
        }
    }

    /**
     * Get table metadata for a specific table
     * 
     * @param schema The database schema
     * @param tb The table name
     * @return The table metadata
     */
    @Override
    public TbMeta getTbMeta(String schema, String tb) {
        if (isClosed.get()) {
            log.warn("MysqlTbMetaManager is closed, cannot get table metadata for {}.{}", schema, tb);
            return null;
        }

        String cacheKey = getCacheKey(schema, tb);
        
        // Try to get from cache first (read lock)
        cacheLock.readLock().lock();
        try {
            TbMeta cachedMeta = tbMetaCache.get(cacheKey);
            if (cachedMeta != null) {
                return cachedMeta;
            }
        } finally {
            cacheLock.readLock().unlock();
        }

        // Load from database (write lock for cache update)
        cacheLock.writeLock().lock();
        try {
            // Double-check pattern to avoid race condition
            TbMeta cachedMeta = tbMetaCache.get(cacheKey);
            if (cachedMeta != null) {
                return cachedMeta;
            }

            TbMeta tableMeta = loadTableMetadata(schema, tb);
            if (tableMeta != null) {
                tbMetaCache.put(cacheKey, tableMeta);
                log.debug("Table metadata loaded and cached for: {}.{}", schema, tb);
            }
            return tableMeta;
        } catch (Exception e) {
            log.error("Failed to load table metadata for {}.{}", schema, tb, e);
            return null;
        } finally {
            cacheLock.writeLock().unlock();
        }
    }

    /**
     * Load table metadata from database
     */
    private TbMeta loadTableMetadata(String schema, String tb) throws SQLException {
        // Each thread gets its own connection from the pool
        Connection conn = null;
        try {
            conn = dataSource.getConnection();

            // Set schema
            conn.setCatalog(schema);
            
            // Get table columns
            List<ColMeta> columns = getTableColumns(conn, schema, tb);
            if (columns.isEmpty()) {
                log.warn("No columns found for table: {}.{}", schema, tb);
                return null;
            }

            // Sort columns by ordinal position
            columns.sort((a, b) -> Integer.compare(a.getOrdinalPosition(), b.getOrdinalPosition()));

            // Get primary key information
            List<ColMeta> primaryKeyCols = getPrimaryKeyColumns(conn, schema, tb, columns);
            
            // Get unique key information
            List<List<ColMeta>> uniqueKeyCols = getUniqueKeyColumns(conn, schema, tb, columns);

            // Extract primary key column names
            List<String> idCols = new ArrayList<>();
            for (ColMeta colMeta : primaryKeyCols) {
                idCols.add(colMeta.getName());
            }

            // Create table metadata
            TbMeta tableMeta = new TbMeta();
            tableMeta.setSchema(schema);
            tableMeta.setTb(tb);
            tableMeta.setAllCols(columns);
            tableMeta.setPrimaryKeyCols(primaryKeyCols);
            tableMeta.setUniqueKeyCols(uniqueKeyCols);
            tableMeta.setIdCols(idCols);

            return tableMeta;
        } finally {
            if (conn != null) {
                try {
                    conn.close();
                } catch (SQLException e) {
                    log.warn("Failed to close database connection", e);
                }
            }
        }
    }

    /**
     * Get table columns information
     */
    private List<ColMeta> getTableColumns(Connection conn, String schema, String tb) throws SQLException {
        List<ColMeta> columns = new ArrayList<>();
        
        try (ResultSet rs = conn.getMetaData().getColumns(schema, null, tb, null)) {
            while (rs.next()) {
                ColMeta colMeta = new ColMeta();
                colMeta.setName(rs.getString("COLUMN_NAME"));
                colMeta.setOrdinalPosition(rs.getInt("ORDINAL_POSITION"));
                colMeta.setMysqlType(rs.getString("TYPE_NAME"));
                colMeta.setSqlType(rs.getInt("DATA_TYPE"));
                colMeta.setLength(rs.getInt("COLUMN_SIZE"));
                colMeta.setPrecision(rs.getInt("COLUMN_SIZE"));
                colMeta.setScale(rs.getInt("DECIMAL_DIGITS"));
                colMeta.setNullable(rs.getInt("NULLABLE") == DatabaseMetaData.columnNullable);
                colMeta.setDefaultValue(rs.getString("COLUMN_DEF"));
                colMeta.setComment(rs.getString("REMARKS"));
                
                // Get additional MySQL-specific information
                setMySQLColumnProperties(conn, schema, tb, colMeta);
                
                columns.add(colMeta);
            }
        }
        
        return columns;
    }

    /**
     * Set MySQL-specific column properties
     */
    private void setMySQLColumnProperties(Connection conn, String schema, String tb, ColMeta colMeta) throws SQLException {
        String sql = """
            SELECT 
                COLUMN_NAME,
                IS_NULLABLE,
                COLUMN_TYPE,
                COLUMN_KEY,
                EXTRA,
                CHARACTER_SET_NAME,
                COLLATION_NAME
            FROM INFORMATION_SCHEMA.COLUMNS 
            WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?
            """;
            
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, schema);
            stmt.setString(2, tb);
            stmt.setString(3, colMeta.getName());
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    colMeta.setNullable("YES".equals(rs.getString("IS_NULLABLE")));
                    colMeta.setCharset(rs.getString("CHARACTER_SET_NAME"));
                    colMeta.setCollation(rs.getString("COLLATION_NAME"));
                    
                    String columnKey = rs.getString("COLUMN_KEY");
                    String extra = rs.getString("EXTRA");
                    
                    colMeta.setPrimaryKey("PRI".equals(columnKey));
                    colMeta.setUniqueKey("UNI".equals(columnKey));
                    colMeta.setAutoIncrement(extra != null && extra.contains("auto_increment"));
                    colMeta.setGenerated(extra != null && extra.contains("STORED GENERATED"));
                }
            }
        }
    }

    /**
     * Get primary key columns
     */
    private List<ColMeta> getPrimaryKeyColumns(Connection conn, String schema, String tb, List<ColMeta> allColumns) throws SQLException {
        List<ColMeta> primaryKeyCols = new ArrayList<>();
        Map<String, ColMeta> columnMap = new HashMap<>();
        
        for (ColMeta col : allColumns) {
            columnMap.put(col.getName().toLowerCase(), col);
        }
        
        try (ResultSet rs = conn.getMetaData().getPrimaryKeys(schema, null, tb)) {
            while (rs.next()) {
                String columnName = rs.getString("COLUMN_NAME");
                ColMeta colMeta = columnMap.get(columnName.toLowerCase());
                if (colMeta != null) {
                    colMeta.setPrimaryKey(true);
                    primaryKeyCols.add(colMeta);
                }
            }
        }
        
        // Sort by key sequence
        primaryKeyCols.sort((a, b) -> {
            try (ResultSet rs = conn.getMetaData().getPrimaryKeys(schema, null, tb)) {
                int seqA = 0, seqB = 0;
                while (rs.next()) {
                    String columnName = rs.getString("COLUMN_NAME");
                    int keySeq = rs.getInt("KEY_SEQ");
                    if (columnName.equals(a.getName())) {
                        seqA = keySeq;
                    }
                    if (columnName.equals(b.getName())) {
                        seqB = keySeq;
                    }
                }
                return Integer.compare(seqA, seqB);
            } catch (SQLException e) {
                return 0;
            }
        });
        
        return primaryKeyCols;
    }

    /**
     * Get unique key columns
     */
    private List<List<ColMeta>> getUniqueKeyColumns(Connection conn, String schema, String tb, List<ColMeta> allColumns) throws SQLException {
        List<List<ColMeta>> uniqueKeyCols = new ArrayList<>();
        Map<String, ColMeta> columnMap = new HashMap<>();
        
        for (ColMeta col : allColumns) {
            columnMap.put(col.getName().toLowerCase(), col);
        }
        
        // Get all indexes
        try (ResultSet rs = conn.getMetaData().getIndexInfo(schema, null, tb, true, false)) {
            Map<String, List<ColMeta>> uniqueIndexes = new HashMap<>();
            
            while (rs.next()) {
                String indexName = rs.getString("INDEX_NAME");
                boolean isUnique = !rs.getBoolean("NON_UNIQUE");
                String columnName = rs.getString("COLUMN_NAME");
                int ordinalPosition = rs.getInt("ORDINAL_POSITION");
                
                if (isUnique && !"PRIMARY".equals(indexName) && columnName != null) {
                    ColMeta colMeta = columnMap.get(columnName.toLowerCase());
                    if (colMeta != null) {
                        uniqueIndexes.computeIfAbsent(indexName, k -> new ArrayList<>()).add(colMeta);
                    }
                }
            }
            
            // Sort columns within each unique index by ordinal position
            for (List<ColMeta> indexColumns : uniqueIndexes.values()) {
                indexColumns.sort((a, b) -> {
                    try (ResultSet rs2 = conn.getMetaData().getIndexInfo(schema, null, tb, true, false)) {
                        int posA = 0, posB = 0;
                        while (rs2.next()) {
                            String columnName = rs2.getString("COLUMN_NAME");
                            int ordinalPos = rs2.getInt("ORDINAL_POSITION");
                            if (columnName.equals(a.getName())) {
                                posA = ordinalPos;
                            }
                            if (columnName.equals(b.getName())) {
                                posB = ordinalPos;
                            }
                        }
                        return Integer.compare(posA, posB);
                    } catch (SQLException e) {
                        return 0;
                    }
                });
                uniqueKeyCols.add(indexColumns);
            }
        }
        
        return uniqueKeyCols;
    }

    /**
     * Invalidate cache for all tables in a schema (internal method, assumes write
     * lock is held)
     */
    private void invalidateSchemaCacheInternal(String schema) {
        if (schema == null) {
            return;
        }
        
        Set<String> keysToRemove = new HashSet<>();
        for (String key : tbMetaCache.keySet()) {
            if (key.startsWith(schema + ".")) {
                keysToRemove.add(key);
            }
        }
        
        for (String key : keysToRemove) {
            tbMetaCache.remove(key);
            columnMetaCache.remove(key);
        }
        
        log.debug("Schema cache invalidated for: {}", schema);
    }

    /**
     * Invalidate cache for all tables in a schema (public method with proper
     * locking)
     */
    public void invalidateSchemaCache(String schema) {
        if (isClosed.get()) {
            log.warn("MysqlTbMetaManager is closed, cannot invalidate schema cache for: {}", schema);
            return;
        }

        cacheLock.writeLock().lock();
        try {
            invalidateSchemaCacheInternal(schema);
        } finally {
            cacheLock.writeLock().unlock();
        }
    }

    /**
     * Check if the manager is closed
     * 
     * @return true if the manager is closed, false otherwise
     */
    public boolean isClosed() {
        return isClosed.get();
    }

    /**
     * Generate cache key for table
     */
    private String getCacheKey(String schema, String tb) {
        return schema + "." + tb;
    }
}