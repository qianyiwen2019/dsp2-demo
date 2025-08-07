package com.dsp.common.config;

import com.dsp.common.meta.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.Test;
import static org.junit.Assert.*;

/**
 * Unit tests for TaskConfig with MysqlCdc and MysqlSync configurations
 */
public class TaskConfigTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    public void testTaskConfigWithMysqlCdcAndMysqlSync() throws Exception {
        // Create test configuration
        TaskConfig taskConfig = new TaskConfig();

        // Create ExtractorConfig (MysqlCdc)
        ExtractorConfig.MysqlCdc extractor = new ExtractorConfig.MysqlCdc();
        extractor.setExtractType(ExtractType.CDC);
        extractor.setDbType(DbType.MYSQL);

        ConnInfo extractorConnInfo = new ConnInfo();
        extractorConnInfo.setUsername("extractor_user");
        extractorConnInfo.setPassword("extractor_pass");
        extractorConnInfo.setHost("localhost");
        extractorConnInfo.setPort(3306);
        extractorConnInfo.setDb("src_db");
        extractor.setConnInfo(extractorConnInfo);

        // Create Position for CDC
        Position.MysqlCdc position = new Position.MysqlCdc();
        position.setServerId("1");
        position.setBinlogFile("mysql-bin.000001");
        position.setBinlogPos(12345L);
        position.setGtids("12345678-1234-1234-1234-123456789012:1-100");
        position.setTimestamp(1714732800000L);
        extractor.setStartPosition(position);

        taskConfig.setExtractor(extractor);

        // Create SinkerConfig (MysqlSync)
        SinkerConfig.MysqlSync sinker = new SinkerConfig.MysqlSync();
        sinker.setSinkType(SinkType.SYNC);
        sinker.setDbType(DbType.MYSQL);

        ConnInfo sinkerConnInfo = new ConnInfo();
        sinkerConnInfo.setUsername("sinker_user");
        sinkerConnInfo.setPassword("sinker_pass");
        sinkerConnInfo.setHost("localhost");
        sinkerConnInfo.setPort(3306);
        sinkerConnInfo.setDb("dst_db");
        sinker.setConnInfo(sinkerConnInfo);

        sinker.setBatchSize(1000);
        sinker.setReplace(true);
        sinker.setDisableForeignKeyChecks(false);

        taskConfig.setSinker(sinker);

        // Create other configurations
        TaskConfig.ParallelizerConfig parallelizer = new TaskConfig.ParallelizerConfig();
        parallelizer.setParallelType(ParallelType.SERIAL);
        parallelizer.setParallelSize(4);
        taskConfig.setParallelizer(parallelizer);

        TaskConfig.PipelineConfig pipeline = new TaskConfig.PipelineConfig();
        pipeline.setBufferSize(10000);
        pipeline.setCheckpointIntervalSecs(60);
        taskConfig.setPipeline(pipeline);

        TaskConfig.LogConfig log = new TaskConfig.LogConfig();
        log.setLogDir("/tmp/logs");
        log.setLogLevel("INFO");
        log.setLog4rsFile("log4rs.xml");
        taskConfig.setLog(log);

        // Test serialization
        String json = objectMapper.writeValueAsString(taskConfig);
        assertNotNull(json);
        assertTrue(json.contains("\"type\":\"MysqlCdc\""));
        assertTrue(json.contains("\"type\":\"MysqlSync\""));
        assertTrue(json.contains("extractor_user"));
        assertTrue(json.contains("sinker_user"));

        // Test deserialization
        TaskConfig deserializedConfig = objectMapper.readValue(json, TaskConfig.class);
        assertNotNull(deserializedConfig);

        // Verify ExtractorConfig
        assertTrue(deserializedConfig.getExtractor() instanceof ExtractorConfig.MysqlCdc);
        ExtractorConfig.MysqlCdc deserializedExtractor = (ExtractorConfig.MysqlCdc) deserializedConfig.getExtractor();
        assertEquals(ExtractType.CDC, deserializedExtractor.getExtractType());
        assertEquals(DbType.MYSQL, deserializedExtractor.getDbType());

        // Verify SinkerConfig
        assertTrue(deserializedConfig.getSinker() instanceof SinkerConfig.MysqlSync);
        SinkerConfig.MysqlSync deserializedSinker = (SinkerConfig.MysqlSync) deserializedConfig.getSinker();
        assertEquals(SinkType.SYNC, deserializedSinker.getSinkType());
        assertEquals(DbType.MYSQL, deserializedSinker.getDbType());
        assertEquals(1000, deserializedSinker.getBatchSize());
        assertTrue(deserializedSinker.isReplace());
        assertFalse(deserializedSinker.isDisableForeignKeyChecks());

        // Verify other configurations
        assertEquals(ParallelType.SERIAL, deserializedConfig.getParallelizer().getParallelType());
        assertEquals(4, deserializedConfig.getParallelizer().getParallelSize());
        assertEquals(10000, deserializedConfig.getPipeline().getBufferSize());
        assertEquals(60, deserializedConfig.getPipeline().getCheckpointIntervalSecs());
        assertEquals("/tmp/logs", deserializedConfig.getLog().getLogDir());
        assertEquals("INFO", deserializedConfig.getLog().getLogLevel());
    }

    @Test
    public void testConfigLoaderWithMysqlCdcAndMysqlSync() throws Exception {
        String testConfigJson = """
            {
              "extractor": {
                "type": "MysqlCdc",
                "extractType": "cdc",
                "dbType": "mysql",
                "connInfo": {
                  "username": "extractor_user",
                  "password": "extractor_pass",
                  "host": "localhost",
                  "port": 3306,
                  "db": "src_db"
                },
                "startPosition": {
                  "type": "MysqlCdc",
                  "serverId": "1",
                  "binlogFile": "mysql-bin.000001",
                  "binlogPos": 12345,
                  "gtids": "12345678-1234-1234-1234-123456789012:1-100",
                  "timestamp": "2023-01-01T12:00:00Z"
                }
              },
              "sinker": {
                "type": "MysqlSync",
                "sinkType": "sync",
                "dbType": "mysql",
                "connInfo": {
                  "username": "sinker_user",
                  "password": "sinker_pass",
                  "host": "localhost",
                  "port": 3306,
                  "db": "dst_db"
                },
                "batchSize": 1000,
                "replace": true,
                "disableForeignKeyChecks": false
              },
              "parallelizer": {
                "parallelType": "serial",
                "parallelSize": 4
              },
              "pipeline": {
                "bufferSize": 10000,
                "checkpointIntervalSecs": 60
              },
              "log": {
                "logDir": "/tmp/logs",
                "logLevel": "INFO",
                "log4rsFile": "log4rs.xml"
              }
            }
            """;

        // Test loading from string
        TaskConfig config = ConfigLoader.loadFromString(testConfigJson);
        assertNotNull(config);

        // Verify ExtractorConfig
        assertTrue(config.getExtractor() instanceof ExtractorConfig.MysqlCdc);
        ExtractorConfig.MysqlCdc extractor = (ExtractorConfig.MysqlCdc) config.getExtractor();
        assertEquals(ExtractType.CDC, extractor.getExtractType());
        assertEquals(DbType.MYSQL, extractor.getDbType());
        assertEquals("extractor_user", extractor.getConnInfo().getUsername());

        // Verify Position
        assertNotNull(extractor.getStartPosition());
        assertEquals("1", extractor.getStartPosition().getServerId());
        assertEquals(12345L, extractor.getStartPosition().getBinlogPos());

        // Verify SinkerConfig
        assertTrue(config.getSinker() instanceof SinkerConfig.MysqlSync);
        SinkerConfig.MysqlSync sinker = (SinkerConfig.MysqlSync) config.getSinker();
        assertEquals(SinkType.SYNC, sinker.getSinkType());
        assertEquals(DbType.MYSQL, sinker.getDbType());
        assertEquals("sinker_user", sinker.getConnInfo().getUsername());
        assertEquals(1000, sinker.getBatchSize());
        assertTrue(sinker.isReplace());
        assertFalse(sinker.isDisableForeignKeyChecks());

        // Test serialization back to JSON
        String serializedJson = ConfigLoader.toJsonString(config);
        assertNotNull(serializedJson);
        assertTrue(serializedJson.contains("MysqlCdc"));
        assertTrue(serializedJson.contains("MysqlSync"));
    }

    @Test
    public void testConfigLoaderSaveAndLoad() throws Exception {
        // Create test configuration
        TaskConfig taskConfig = new TaskConfig();

        ExtractorConfig.MysqlCdc extractor = new ExtractorConfig.MysqlCdc();
        extractor.setExtractType(ExtractType.CDC);
        extractor.setDbType(DbType.MYSQL);

        ConnInfo connInfo = new ConnInfo();
        connInfo.setUsername("test_user");
        connInfo.setPassword("test_pass");
        connInfo.setHost("localhost");
        connInfo.setPort(3306);
        connInfo.setDb("test_db");
        extractor.setConnInfo(connInfo);

        taskConfig.setExtractor(extractor);

        SinkerConfig.MysqlSync sinker = new SinkerConfig.MysqlSync();
        sinker.setSinkType(SinkType.SYNC);
        sinker.setDbType(DbType.MYSQL);
        sinker.setConnInfo(connInfo);
        sinker.setBatchSize(500);
        sinker.setReplace(false);
        sinker.setDisableForeignKeyChecks(true);
        taskConfig.setSinker(sinker);

        // Save to temporary file
        String tempFile = "temp_config.json";
        try {
            ConfigLoader.saveToFile(taskConfig, tempFile);

            // Load from file
            TaskConfig loadedConfig = ConfigLoader.loadFromFile(tempFile);
            assertNotNull(loadedConfig);

            // Verify loaded configuration
            assertTrue(loadedConfig.getExtractor() instanceof ExtractorConfig.MysqlCdc);
            assertTrue(loadedConfig.getSinker() instanceof SinkerConfig.MysqlSync);

            ExtractorConfig.MysqlCdc loadedExtractor = (ExtractorConfig.MysqlCdc) loadedConfig.getExtractor();
            assertEquals(ExtractType.CDC, loadedExtractor.getExtractType());
            assertEquals("test_user", loadedExtractor.getConnInfo().getUsername());

            SinkerConfig.MysqlSync loadedSinker = (SinkerConfig.MysqlSync) loadedConfig.getSinker();
            assertEquals(SinkType.SYNC, loadedSinker.getSinkType());
            assertEquals(500, loadedSinker.getBatchSize());
            assertFalse(loadedSinker.isReplace());
            assertTrue(loadedSinker.isDisableForeignKeyChecks());

        } finally {
            // Clean up
            java.io.File file = new java.io.File(tempFile);
            if (file.exists()) {
                file.delete();
            }
        }
    }
}