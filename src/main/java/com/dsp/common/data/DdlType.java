package com.dsp.common.data;

/**
 * DdlType enum - represents the type of DDL operation
 */
public enum DdlType {
    CREATE_DATABASE("create_database"),
    DROP_DATABASE("drop_database"),
    CREATE_SCHEMA("create_schema"),
    DROP_SCHEMA("drop_schema"),
    CREATE_TABLE("create_table"),
    DROP_TABLE("drop_table"),
    TRUNCATE_TABLE("truncate_table"),
    RENAME_TABLE("rename_table"),
    ALTER_DATABASE("alter_database"),
    ALTER_SCHEMA("alter_schema"),
    ALTER_TABLE("alter_table"),
    CREATE_INDEX("create_index"),
    DROP_INDEX("drop_index"),
    UNKNOWN("unknown");

    private final String value;

    DdlType(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    @Override
    public String toString() {
        return value;
    }
} 