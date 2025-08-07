package com.dsp.common.meta;

import com.fasterxml.jackson.annotation.JsonEnumDefaultValue;
import com.fasterxml.jackson.annotation.JsonValue;
import org.apache.commons.lang3.EnumUtils;

/**
 * Sink type enumeration
 */
public enum SinkType {
    @JsonEnumDefaultValue
    SYNC("sync"),
    CHECK("check");

    private final String value;

    SinkType(String value) {
        this.value = value;
    }

    @JsonValue
    public String getValue() {
        return value;
    }

    public static SinkType fromString(String text) {
        return EnumUtils.getEnum(SinkType.class, text.toUpperCase());
    }

    @Override
    public String toString() {
        return value;
    }
}