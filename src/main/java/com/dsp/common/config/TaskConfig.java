package com.dsp.common.config;

import com.dsp.common.meta.*;
import lombok.Data;

@Data
public class TaskConfig {
    private ExtractorConfig extractor;
    private FilterConfig filter;
    private SinkerConfig sinker;
    private RouterConfig router;
    private ParallelizerConfig parallelizer;
    private PipelineConfig pipeline;
    private LogConfig log;

    // Parallelizer configuration class
    @Data
    public static class ParallelizerConfig {
        private ParallelType parallelType;
        private int parallelSize;
    }

    // Pipeline configuration class
    @Data
    public static class PipelineConfig {
        private int bufferSize;
        private int batchSize;
        private long batchTimeoutMs;
        private int checkpointIntervalSecs;
    }

    // Runtime configuration class
    @Data
    public static class LogConfig {
        private String logDir;
        private String logLevel;
        private String log4rsFile;
    }

}
