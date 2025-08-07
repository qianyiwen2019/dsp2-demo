package com.dsp.common.config;

import com.dsp.common.meta.*;
import lombok.Data;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import lombok.EqualsAndHashCode;

/**
 * Extractor configuration
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = ExtractorConfig.MysqlSnapshot.class, name = "MysqlSnapshot"),
        @JsonSubTypes.Type(value = ExtractorConfig.MysqlCdc.class, name = "MysqlCdc"),
        @JsonSubTypes.Type(value = ExtractorConfig.MysqlCanalCdc.class, name = "MysqlCanalCdc"),
        })
@Data
public abstract class ExtractorConfig {

    private ExtractType extractType;
    private DbType dbType;
    private ConnInfo connInfo;

    /**
     * MySQL Snapshot configuration
     */
    @Data
    @EqualsAndHashCode(callSuper = false)
    public static class MysqlSnapshot extends ExtractorConfig {
        private int batchSize;
    }

    /**
     * MySQL CDC configuration
     */
    @Data
    @EqualsAndHashCode(callSuper = false)
    public static class MysqlCdc extends ExtractorConfig {
        private boolean gtidEnabled;
        private Position.MysqlCdc startPosition;
        private long slaveId;
    }

    @Data
    @EqualsAndHashCode(callSuper = false)
    public static class MysqlCanalCdc extends MysqlCdc {
        private int memoryStorageBufferSize = 1024;
        private int transactionSize = 128;
        private int defaultConnectionTimeoutInSeconds = 30;
        private int receiveBufferSize = 65536;
        private int sendBufferSize = 65536;
        private boolean needLoopbackFilter = true;
        private boolean enableHeartBeat = true;
        private boolean enableTableLevelTopic = false;
        private boolean enablePKLevelPartition = true;
        private String detectingSQL = "insert into retl.xdual values(2,now()) on duplicate key update x=now()";
        private boolean filterTableError = false;
        private boolean ssl = true;
        private int stuckExitTime = 120;
        private int flowThreshold = 5000;
    }
}