package com.dsp.common.data;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import com.dsp.common.schema.TbMeta;

import lombok.Data;

/**
 * Java translation of Rust RowData structure
 * Represents a row of data with schema, table, row type, and before/after values
 */
@Data
public class DmlData {
    private String schema;
    private String tb;
    private DmlType dmlType;
    private Map<String, ColValue> before;
    private Map<String, ColValue> after;
    private int dataSize;

    // Default constructor
    public DmlData() {
        this.dataSize = 0;
    }

    public DmlData(String schema, String tb, DmlType dmlType,
            Map<String, ColValue> before, Map<String, ColValue> after) {
        this.schema = schema;
        this.tb = tb;
        this.dmlType = dmlType;
        this.before = before;
        this.after = after;
        this.dataSize = getDataMallocSize();
    }

    /**
     * Reverse the row data (swap before/after and invert row type)
     */
    public DmlData reverse() {
        DmlType newDmlType;
        switch (this.dmlType) {
            case INSERT:
                newDmlType = DmlType.DELETE;
                break;
            case UPDATE:
                newDmlType = DmlType.UPDATE;
                break;
            case DELETE:
                newDmlType = DmlType.INSERT;
                break;
            default:
                newDmlType = this.dmlType;
        }

        return new DmlData(
            this.schema,
            this.tb,
                newDmlType,
                    this.after,
            this.before
        );
    }

    /**
     * Split update row data into delete and insert operations
     */
    public DmlData[] splitUpdateRowData() {
        DmlData delete = new DmlData(
            this.schema,
            this.tb,
                DmlType.DELETE,
                    this.before,
            null
        );

        DmlData insert = new DmlData(
            this.schema,
            this.tb,
                DmlType.INSERT,
                    null,
            this.after
        );

        return new DmlData[] { delete, insert };
    }

    /**
     * Build insert row data from after values and table metadata
     */
    public static DmlData buildInsertRowData(Map<String, ColValue> after, TbMeta tbMeta) {
        return new DmlData(
            tbMeta.getSchema(),
            tbMeta.getTb(),
                DmlType.INSERT,
                    null,
            after
        );
    }

    /**
     * Get hash code for the row data based on table metadata
     */
    public long getHashCode(TbMeta tbMeta) {
        Map<String, ColValue> colValues;
        
        if (this.dmlType == DmlType.INSERT) {
            colValues = this.after;
        } else {
            colValues = this.before;
        }

        if (colValues == null) {
            return 0;
        }

        // Refer to Java List.hashCode() implementation
        long hashCode = 1L;
        for (String col : tbMeta.getIdCols()) {
            ColValue colValue = colValues.get(col);
            if (colValue == null) {
                return 0; // Return 0 to stop merging to avoid batch deleting
            }
            long colHashCode = colValue.hashCode();
            if (colHashCode == 0) {
                return 0; // Return 0 to stop merging to avoid batch deleting
            }
            hashCode = 31 * hashCode + colHashCode;
        }
        return hashCode;
    }

    /**
     * Refresh data size calculation
     */
    public void refreshDataSize() {
        this.dataSize = getDataMallocSize();
    }

    /**
     * Calculate the memory allocation size
     */
    private int getDataMallocSize() {
        int size = 0;
        
        if (this.before != null) {
            for (ColValue value : this.before.values()) {
                size += value.getMallocSize();
            }
        }
        
        if (this.after != null) {
            for (ColValue value : this.after.values()) {
                size += value.getMallocSize();
            }
        }
        
        return size;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        DmlData rowData = (DmlData) obj;
        return dataSize == rowData.dataSize &&
               Objects.equals(schema, rowData.schema) &&
               Objects.equals(tb, rowData.tb) &&
                dmlType == rowData.dmlType &&
               Objects.equals(before, rowData.before) &&
               Objects.equals(after, rowData.after);
    }

    @Override
    public int hashCode() {
        return Objects.hash(schema, tb, dmlType, before, after, dataSize);
    }

    @Override
    public String toString() {
        return "RowData{" +
               "schema='" + schema + '\'' +
               ", tb='" + tb + '\'' +
                ", dmlType=" + dmlType +
               ", before=" + before +
               ", after=" + after +
               ", dataSize=" + dataSize +
               '}';
    }
}


