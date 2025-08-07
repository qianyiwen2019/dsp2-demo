package com.dsp.common.meta;

import com.fasterxml.jackson.annotation.JsonEnumDefaultValue;
import com.fasterxml.jackson.annotation.JsonValue;
import org.apache.commons.lang3.EnumUtils;

/**
 * Extract type enumeration
 */
public enum ExtractType {
    @JsonEnumDefaultValue
    SNAPSHOT("snapshot"),
    CDC("cdc"),
    CHECK_LOG("check_log"),
    STRUCTURE("structure");

    private final String value;

    ExtractType(String value) {
        this.value = value;
    }

    @JsonValue
    public String getValue() {
        return value;
    }

    public static ExtractType fromString(String text) {
        return EnumUtils.getEnum(ExtractType.class, text.toUpperCase());
    }

    @Override
    public String toString() {
        return value;
    }
}