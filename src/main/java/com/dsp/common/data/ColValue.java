package com.dsp.common.data;

import lombok.Data;

@Data
public class ColValue {
    private Object value;
    private String mysqlType;
    private int sqlType;
    private long mallocSize;
    private boolean isNull;
    
    public ColValue() {}
    
    public ColValue(Object value, String mysqlType, int sqlType, long mallocSize, boolean isNull) {
        this.value = value;
        this.mysqlType = mysqlType;
        this.sqlType = sqlType;
        this.mallocSize = mallocSize;
        this.isNull = isNull;
    }
    
    // Abstract methods that must be implemented by all subclasses
    public int getMallocSize() {
        return (int) mallocSize;
    }
    
    @Override
    public String toString() {
        return "ColValue{" +
                "value='" + value + '\'' +
                ", mysqlType='" + mysqlType + '\'' +
                ", sqlType=" + sqlType +
                ", mallocSize=" + mallocSize +
                '}';
    }
    
    @Override
    public int hashCode() {
        final int prime = 31;
        int result = 1;
        result = prime * result + ((value == null) ? 0 : value.hashCode());
        result = prime * result + ((mysqlType == null) ? 0 : mysqlType.hashCode());
        result = prime * result + sqlType;
        result = prime * result + (int) (mallocSize ^ (mallocSize >>> 32));
        return result;
    }
    
    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        ColValue colValue = (ColValue) obj;
        if (sqlType != colValue.sqlType) return false;
        if (mallocSize != colValue.mallocSize) return false;
        if (value == null ? colValue.value != null : !value.equals(colValue.value)) return false;
        return mysqlType == null ? colValue.mysqlType == null : mysqlType.equals(colValue.mysqlType);
    }
}