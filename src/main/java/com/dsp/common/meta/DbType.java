package com.dsp.common.meta;

import com.fasterxml.jackson.annotation.JsonEnumDefaultValue;
import com.fasterxml.jackson.annotation.JsonValue;
import org.apache.commons.lang3.EnumUtils;

/**
 * Database type enumeration
 */
public enum DbType {
    @JsonEnumDefaultValue
    MYSQL("mysql"),
    
    MONGO("mongo");

    private final String value;

    DbType(String value) {
        this.value = value;
    }

    @JsonValue
    public String getValue() {
        return value;
    }

    public static DbType fromString(String text) {
        return EnumUtils.getEnum(DbType.class, text.toUpperCase());
    }

    @Override
    public String toString() {
        return value;
    }
}