package com.dsp.common.data;

import com.dsp.common.meta.Position;
import lombok.Data;

/**
 * Java translation of Rust DtData structure
 * Represents different types of data in the data transformation pipeline
 * Only includes DDL, DML, Begin, Commit, and Heartbeat variants
 */
@Data
public abstract class DataItem {
    protected Position position;
    protected String dataOriginNode;

    // Abstract methods that must be implemented by all subclasses
    public abstract int getDataSize();

    public Position getPosition() {
        return position;
    }

    public String getDataOriginNode() {
        return dataOriginNode;
    }

    @Override
    public abstract String toString();

    // Begin data - represents transaction begin
    public static class Begin extends DataItem {
        public static final Begin INSTANCE = new Begin(null, null);

        private Begin(Position position, String dataOriginNode) {
            this.position = position;
            this.dataOriginNode = dataOriginNode;
        }

        @Override
        public int getDataSize() {
            return 0;
        }

        @Override
        public String toString() {
            return "DtData.Begin{}";
        }
    }

    // Commit data - represents transaction commit
    public static class Commit extends DataItem {
        private String xid;

        public Commit(Position position, String dataOriginNode, String xid) {
            this.xid = xid;
            this.position = position;
            this.dataOriginNode = dataOriginNode;
        }

        public String getXid() {
            return xid;
        }

        public void setXid(String xid) {
            this.xid = xid;
        }

        @Override
        public int getDataSize() {
            return 0;
        }

        @Override
        public String toString() {
            return "DtData.Commit{xid='" + xid + "'}";
        }
    }

    // Heartbeat data - represents heartbeat signal
    public static class Heartbeat extends DataItem {

        private Heartbeat(Position position, String dataOriginNode) {
            this.position = position;
            this.dataOriginNode = dataOriginNode;
        }

        @Override
        public int getDataSize() {
            return 0;
        }

        @Override
        public String toString() {
            return "DtData.Heartbeat{}";
        }
    }

    // DDL data - represents Data Definition Language operations
    public static class Ddl extends DataItem {
        private DdlData ddlData;

        public Ddl(DdlData ddlData, Position position, String dataOriginNode) {
            this.ddlData = ddlData;
            this.position = position;
            this.dataOriginNode = dataOriginNode;
        }

        public DdlData getDdlData() {
            return ddlData;
        }

        public void setDdlData(DdlData ddlData) {
            this.ddlData = ddlData;
        }

        @Override
        public int getDataSize() {
            return 0; // DDL data size is not tracked
        }

        @Override
        public String toString() {
            return "DtData.Ddl{ddlData=" + ddlData + "}";
        }
    }

    // DML data - represents Data Manipulation Language operations
    @Data
    public static class Dml extends DataItem {
        private DmlData data;

        public Dml(DmlData data, Position position, String dataOriginNode) {
            this.data = data;
            this.position = position;
            this.dataOriginNode = dataOriginNode;
        }

        @Override
        public int getDataSize() {
            return data != null ? data.getDataSize() : 0;
        }

        @Override
        public String toString() {
            return "DtData.Dml{rowData=" + data + "}";
        }
    }
}