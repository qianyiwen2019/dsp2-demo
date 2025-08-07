package com.dsp.common.data;

import java.util.Objects;

import com.dsp.common.meta.DbType;

/**
 * Java translation of Rust DdlData structure
 * Represents DDL (Data Definition Language) data with schema, query, and statement information
 */
public class DdlData {
    private String defaultSchema;
    private String query;
    private DdlType ddlType;
    private DbType dbType;

    // Default constructor
    public DdlData() {
        this.ddlType = DdlType.UNKNOWN;
        this.dbType = DbType.MYSQL;
    }

    public DdlData(String defaultSchema, String query, DdlType ddlType, 
            DbType dbType) {
        this.defaultSchema = defaultSchema;
        this.query = query;
        this.ddlType = ddlType;
        this.dbType = dbType;
    }

    // Getters and Setters
    public String getDefaultSchema() {
        return defaultSchema;
    }

    public void setDefaultSchema(String defaultSchema) {
        this.defaultSchema = defaultSchema;
    }

    public String getQuery() {
        return query;
    }

    public void setQuery(String query) {
        this.query = query;
    }

    public DdlType getDdlType() {
        return ddlType;
    }

    public void setDdlType(DdlType ddlType) {
        this.ddlType = ddlType;
    }

    public DbType getDbType() {
        return dbType;
    }

    public void setDbType(DbType dbType) {
        this.dbType = dbType;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        DdlData ddlData = (DdlData) obj;
        return Objects.equals(defaultSchema, ddlData.defaultSchema) &&
               Objects.equals(query, ddlData.query) &&
               ddlType == ddlData.ddlType &&
                dbType == ddlData.dbType;
    }

    @Override
    public int hashCode() {
        return Objects.hash(defaultSchema, query, ddlType, dbType);
    }

    @Override
    public String toString() {
        return "DdlData{" +
               "defaultSchema='" + defaultSchema + '\'' +
               ", query='" + query + '\'' +
               ", ddlType=" + ddlType +
                ", dbType=" + dbType +
               '}';
    }
}
/**
 * SchemaTable class - represents schema and table name pair
 */
class SchemaTable {
    private String schema;
    private String table;

    public SchemaTable(String schema, String table) {
        this.schema = schema;
        this.table = table;
    }

    public String getSchema() {
        return schema;
    }

    public void setSchema(String schema) {
        this.schema = schema;
    }

    public String getTable() {
        return table;
    }

    public void setTable(String table) {
        this.table = table;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        SchemaTable that = (SchemaTable) obj;
        return Objects.equals(schema, that.schema) &&
               Objects.equals(table, that.table);
    }

    @Override
    public int hashCode() {
        return Objects.hash(schema, table);
    }

    @Override
    public String toString() {
        return "SchemaTable{" +
               "schema='" + schema + '\'' +
               ", table='" + table + '\'' +
               '}';
    }
}