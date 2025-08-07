package com.dsp.common.meta;

import com.fasterxml.jackson.annotation.JsonEnumDefaultValue;
import com.fasterxml.jackson.annotation.JsonValue;
import org.apache.commons.lang3.EnumUtils;

/**
 * Conflict policy enumeration
 */
public enum ConflictPolicy {
    IGNORE("ignore"),
    @JsonEnumDefaultValue
    INTERRUPT("interrupt");

    private final String value;

    ConflictPolicy(String value) {
        this.value = value;
    }

    @JsonValue
    public String getValue() {
        return value;
    }

    public static ConflictPolicy fromString(String text) {
        return EnumUtils.getEnum(ConflictPolicy.class, text.toUpperCase());
    }

    @Override
    public String toString() {
        return value;
    }
}