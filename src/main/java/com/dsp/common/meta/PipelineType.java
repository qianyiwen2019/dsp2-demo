package com.dsp.common.meta;

import com.fasterxml.jackson.annotation.JsonEnumDefaultValue;
import com.fasterxml.jackson.annotation.JsonValue;
import org.apache.commons.lang3.EnumUtils;

/**
 * Pipeline type enumeration
 */
public enum PipelineType {
    @JsonEnumDefaultValue
    BASIC("basic");

    private final String value;

    PipelineType(String value) {
        this.value = value;
    }

    @JsonValue
    public String getValue() {
        return value;
    }

    public static PipelineType fromString(String text) {
        return EnumUtils.getEnum(PipelineType.class, text.toUpperCase());
    }

    @Override
    public String toString() {
        return value;
    }
}