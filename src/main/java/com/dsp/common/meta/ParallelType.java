package com.dsp.common.meta;

import com.fasterxml.jackson.annotation.JsonEnumDefaultValue;
import com.fasterxml.jackson.annotation.JsonValue;
import org.apache.commons.lang3.EnumUtils;

/**
 * Parallel type enumeration
 */
public enum ParallelType {
    @JsonEnumDefaultValue
    SERIAL("serial"),
    SNAPSHOT("snapshot"),
    RDB_PARTITION("rdb_partition"),
    RDB_MERGE("rdb_merge"),
    RDB_CHECK("rdb_check"),
    TABLE("table"),
    MONGO("mongo");

    private final String value;

    ParallelType(String value) {
        this.value = value;
    }

    @JsonValue
    public String getValue() {
        return value;
    }

    public static ParallelType fromString(String text) {
        return EnumUtils.getEnum(ParallelType.class, text.toUpperCase());
    }

    @Override
    public String toString() {
        return value;
    }
}