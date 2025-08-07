package com.dsp.common.config;

import com.dsp.common.meta.*;
import lombok.Data;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import lombok.EqualsAndHashCode;

/**
 * Sinker configuration
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = SinkerConfig.MysqlSync.class, name = "MysqlSync"),
        @JsonSubTypes.Type(value = SinkerConfig.MysqlCheck.class, name = "MysqlCheck"),
})
@Data
public abstract class SinkerConfig {

    private SinkType sinkType;
    private DbType dbType;
    private ConnInfo connInfo;

    /**
     * MySQL Sync configuration
     */
    @Data
    @EqualsAndHashCode(callSuper = false)
    public static class MysqlSync extends SinkerConfig {
        private int batchSize;
        private boolean replace;
        private boolean disableForeignKeyChecks;
    }

    /**
     * MySQL Check configuration
     */
    @Data
    @EqualsAndHashCode(callSuper = false)
    public static class MysqlCheck extends SinkerConfig {
        private int batchSize;
        private String checkLogDir;
    }
}