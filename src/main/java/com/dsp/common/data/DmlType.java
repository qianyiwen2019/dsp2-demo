package com.dsp.common.data;

/**
 * DmlType enum - represents the type of dml operation
 */
public enum DmlType {
    INSERT("insert"),
    UPDATE("update"),
    DELETE("delete");

    private final String value;

    DmlType(String value) {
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