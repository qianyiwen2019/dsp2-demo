package com.dsp.common.meta;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import lombok.Data;
import lombok.EqualsAndHashCode;

/**
 * Position configuration
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = Position.RdbSnapshot.class, name = "RdbSnapshot"),
        @JsonSubTypes.Type(value = Position.RdbSnapshotFinished.class, name = "RdbSnapshotFinished"),
        @JsonSubTypes.Type(value = Position.MysqlCdc.class, name = "MysqlCdc")
})
@Data
public abstract class Position {

    /**
     * MySQL Snapshot position
     */
    @Data
    @EqualsAndHashCode(callSuper = false)
    public static class RdbSnapshot extends Position {
        private DbType dbType;
        private TbInfo tbInfo;
        private String orderCol;
        private String value;
    }

    /**
     * RDB Snapshot Finished position
     */
    @Data
    @EqualsAndHashCode(callSuper = false)
    public static class RdbSnapshotFinished extends Position {
        private DbType dbType;
        private TbInfo tbInfo;
    }

    /**
     * MySQL CDC position
     */
    @Data
    @EqualsAndHashCode(callSuper = false)
    public static class MysqlCdc extends Position {
        private String serverId;
        private String binlogFile;
        private long binlogPos;
        private String gtids;
        private long timestamp;
    }
}