package com.dsp;

import com.dsp.common.config.*;
import com.dsp.common.data.DataItem;
import com.dsp.common.meta.*;
import com.dsp.common.schema.MysqlTbMetaManager;
import com.dsp.extractor.MysqlCanalCdcExtractor;
import com.dsp.parallelizer.Parallelizer;
import com.dsp.parallelizer.SerialParallelizer;
import com.dsp.parallelizer.TableParallelizer;
import com.dsp.pipeline.Pipeline;
import com.dsp.pipeline.RingBufferQueue;
import com.dsp.processor.Router;
import com.dsp.sinker.MysqlDataWriteSinker;
import com.dsp.sinker.Sinker;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

/**
 * Canal提取器与MySQL数据接收器集成示例
 * 演示如何将MySQL binlog数据同步到目标MySQL数据库
 */
@Slf4j
public class PumperExample {

    public static void main(String[] args) {
        PumperExample example = new PumperExample();
        example.runExample();
    }


    public void runExample() {
        try {
            log.info("开始Canal提取器与MySQL数据接收器集成示例...");

            // 从JSON文件加载TaskConfig
            String configFile = "task-config-formatted.json";
            TaskConfig taskConfig = ConfigLoader.loadFromFile(configFile);
            log.info("成功加载配置文件: {}", configFile);

            // 从TaskConfig初始化组件
            initializeFromTaskConfig(taskConfig);

        } catch (Exception e) {
            log.error("示例运行失败: {}", e.getMessage(), e);
        }

        log.info("Canal提取器与MySQL数据接收器集成示例完成");
    }

    /**
     * 从TaskConfig初始化组件
     */
    private void initializeFromTaskConfig(TaskConfig taskConfig) throws Exception {
        log.info("从TaskConfig初始化组件...");

        // 1. 创建共享的 MysqlTbMetaManager
        SinkerConfig.MysqlSync sinkerConfig = (SinkerConfig.MysqlSync) taskConfig.getSinker();
        MysqlTbMetaManager metaManager = createMetaManager(sinkerConfig);

        // 2. 创建 MysqlDataSinker
        List<MysqlDataWriteSinker> mysqlDataSinkers = new ArrayList<>();
        List<Sinker> sinkers = new ArrayList<>();

        int parallelSize = taskConfig.getParallelizer().getParallelSize();
        for (int i = 0; i < parallelSize; i++) {
            MysqlDataWriteSinker mysqlDataSinker = new MysqlDataWriteSinker(sinkerConfig, metaManager);
            mysqlDataSinkers.add(mysqlDataSinker);
            sinkers.add(mysqlDataSinker);
            log.info("MySQL数据接收器 {} 创建成功", i);
        }

        // 3. 创建 Parallelizer
        Parallelizer parallelizer;
        if (taskConfig.getParallelizer().getParallelType() == ParallelType.TABLE) {
            parallelizer = new TableParallelizer(sinkers);
        } else {
            // SerialParallelizer 只接受单个 sinker，使用第一个
            parallelizer = new SerialParallelizer(sinkers.get(0));
        }
        parallelizer.init();

        // 4. 创建 Processor:
        // Router
        Router router = new Router(taskConfig.getRouter());

        // 5. 创建 Pipeline
        Pipeline pipeline = new Pipeline();
        pipeline.setParallelizer(parallelizer);
        pipeline.setBatchSize(taskConfig.getPipeline().getBatchSize());
        pipeline.setBatchTimeoutMs(taskConfig.getPipeline().getBatchTimeoutMs());
        pipeline.setRouter(router);

        // 6. 创建数据缓存 RingBufferQueue
        RingBufferQueue<DataItem> entryQueue = new RingBufferQueue<>(
                taskConfig.getPipeline().getBufferSize(),
                pipeline::process);
        pipeline.setEntryQueue(entryQueue);

        // 7. 创建 Extractor
        ExtractorConfig.MysqlCanalCdc extractorConfig = (ExtractorConfig.MysqlCanalCdc) taskConfig.getExtractor();
        MysqlCanalCdcExtractor extractor = new MysqlCanalCdcExtractor(
                extractorConfig, taskConfig.getFilter(), "example", entryQueue);
        pipeline.setExtractor(extractor);

        // 启动Pipeline
        pipeline.start();

        // 运行一段时间后停止
        log.info("运行60秒后停止...");
        Thread.sleep(60000000);

        // 停止所有组件
        log.info("停止所有组件...");
        pipeline.stop();

        // 打印最终统计信息
        printFinalStatistics(extractor, pipeline, parallelizer, mysqlDataSinkers.get(0));
    }

    /**
     * 创建共享的 MysqlTbMetaManager
     */
    private MysqlTbMetaManager createMetaManager(SinkerConfig.MysqlSync sinkerConfig) {
        try {
            // 构建JDBC URL
            String jdbcUrl = String.format(
                    "jdbc:mysql://%s:%d?useSSL=false&serverTimezone=UTC&allowPublicKeyRetrieval=true",
                    sinkerConfig.getConnInfo().getHost(),
                    sinkerConfig.getConnInfo().getPort());

            log.info("Creating MysqlTbMetaManager for target database: {}", jdbcUrl);

            // 创建简单的 DataSource
            DataSource dataSource = new SimpleDataSource(
                    jdbcUrl,
                    sinkerConfig.getConnInfo().getUsername(),
                    sinkerConfig.getConnInfo().getPassword());

            // 创建并初始化 MysqlTbMetaManager
            MysqlTbMetaManager metaManager = new MysqlTbMetaManager(dataSource);
            log.info("MysqlTbMetaManager created successfully");

            return metaManager;
        } catch (Exception e) {
            log.error("Failed to create MysqlTbMetaManager: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to create MysqlTbMetaManager", e);
        }
    }

    /**
     * 简单的 DataSource 实现
     */
    private static class SimpleDataSource implements DataSource {
        private final String url;
        private final String username;
        private final String password;

        public SimpleDataSource(String url, String username, String password) {
            this.url = url;
            this.username = username;
            this.password = password;
        }

        @Override
        public Connection getConnection() throws SQLException {
            return DriverManager.getConnection(url, username, password);
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return DriverManager.getConnection(url, username, password);
        }

        @Override
        public <T> T unwrap(Class<T> iface) throws SQLException {
            throw new SQLException("Unwrap not supported");
        }

        @Override
        public boolean isWrapperFor(Class<?> iface) throws SQLException {
            return false;
        }

        @Override
        public java.io.PrintWriter getLogWriter() throws SQLException {
            return null;
        }

        @Override
        public void setLogWriter(java.io.PrintWriter out) throws SQLException {
        }

        @Override
        public void setLoginTimeout(int seconds) throws SQLException {
        }

        @Override
        public int getLoginTimeout() throws SQLException {
            return 0;
        }

        @Override
        public java.util.logging.Logger getParentLogger() throws java.sql.SQLFeatureNotSupportedException {
            throw new java.sql.SQLFeatureNotSupportedException("Parent logger not supported");
        }
    }

    /**
     * 打印最终统计信息
     */
    private void printFinalStatistics(MysqlCanalCdcExtractor extractor, Pipeline pipeline,
            Parallelizer tableParallelizer,
            MysqlDataWriteSinker mysqlDataSinker) {
        log.info("=== 最终统计信息 ===");

        // Pipeline统计
        Pipeline.ProcessingStats processingStats = pipeline.getProcessingStats();
        log.info("Pipeline处理统计: {}", processingStats);

        // TableParallelizer统计
        Parallelizer.SinkStats sinkStats = tableParallelizer.getStats();
        log.info("TableParallelizer统计: {}", sinkStats);

        // MySQL数据接收器统计
        MysqlDataWriteSinker.SinkStats mysqlSinkStats = mysqlDataSinker.getStats();
        log.info("MySQL数据接收器统计: {}", mysqlSinkStats);

        log.info("==================");
    }
}