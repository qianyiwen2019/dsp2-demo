package com.dsp.extractor;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.alibaba.otter.canal.protocol.ClientIdentity;
import com.alibaba.otter.canal.protocol.Message;
import com.alibaba.otter.canal.server.embedded.CanalServerWithEmbedded;
import com.dsp.common.config.ExtractorConfig;
import com.dsp.common.config.FilterConfig;
import com.dsp.common.data.ColValue;
import com.dsp.common.data.DdlData;
import com.dsp.common.data.DdlType;
import com.dsp.common.data.DataItem;
import com.dsp.common.data.DmlData;
import com.dsp.common.data.DmlType;
import com.dsp.common.meta.DbType;
import com.dsp.common.meta.Position;
import com.dsp.extractor.canal.CanalInstanceGenerator;
import com.dsp.extractor.canal.SSLMode;
import com.dsp.pipeline.RingBufferQueue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.LockSupport;

@Slf4j
public class MysqlCanalCdcExtractor extends Extractor {
    private ExtractorConfig.MysqlCanalCdc extractorConfig;
    private FilterConfig filterConfig;
    private String name;
    private CanalServerWithEmbedded canalServer;
    ClientIdentity clientId;

    // RingBufferQueue for data transmission
    private RingBufferQueue<DataItem> entryQueue;
    private volatile boolean running = false;

    private final String DATA_ORIGIN_NODE = "mysql-canal";

    /**
     * Constructor with custom RingBufferQueue
     */
    public MysqlCanalCdcExtractor(ExtractorConfig.MysqlCanalCdc extractorConfig, FilterConfig filterConfig,
            String name, RingBufferQueue<DataItem> entryQueue) {
        this.extractorConfig = extractorConfig;
        this.filterConfig = filterConfig;
        this.name = name;
        this.entryQueue = entryQueue;
    }

    @Override
    public void extract() {
        init();
        while (running) {
            try {
                processMessages();
            } catch (Exception e) {
                log.error("Error processing messages", e);
            }
        }
    }

    @Override
    public void init() {
        clientId = new ClientIdentity(name, (short) 0);
        canalServer = CanalServerWithEmbedded.instance();
        canalServer.setCanalInstanceGenerator(new CanalInstanceGenerator(extractorConfig, filterConfig));

        // canal config must have
        if (Optional.ofNullable(extractorConfig.isSsl()).orElse(false)) {
            System.setProperty("canal.ssl.mode", SSLMode.REQUIRED);
        } else {
            System.setProperty("canal.ssl.mode", SSLMode.DISABLED);
        }

        try {
            canalServer.start();
            canalServer.start(name);
            canalServer.subscribe(clientId);
            running = true;
            log.info("canal start " + name + " and subscribe successful");
        } catch (Throwable e) {
            if (Objects.nonNull(this.canalServer) && this.canalServer.isStart()) {
                try {
                    this.canalServer.stop();
                    log.info("canal stop successful");
                } catch (Throwable ex) {
                    log.error("canal raise this Exception:stop canal failed", e);
                }
            }
            throw e;
        }
    }

    private void processMessages() {

        Message message = canalServer.get(clientId, 100);

        if (message.getEntries().isEmpty()) {
            LockSupport.parkNanos(5 * 1000 * 1000);
            return;
        }

        processMessage(message);
    }

    private void processMessage(Message message) {
        List<CanalEntry.Entry> entries = message.getEntries();

        for (CanalEntry.Entry entry : entries) {
            // Convert CanalEntry.Entry to DataItem
            List<DataItem> itemList = convertEntryToDataItem(entry);

            // Publish DataItem to RingBufferQueue
            boolean published = entryQueue.publishList(itemList);
            if (!published) {
                log.warn("Failed to publish DataItem to queue: {}", entry.getHeader().getLogfileName());
            }
        }
    }

    /**
     * Convert CanalEntry.Entry to DataItem
     */
    private List<DataItem> convertEntryToDataItem(CanalEntry.Entry entry) {
        // Create position from entry header
        Position.MysqlCdc position = new Position.MysqlCdc();
        position.setServerId(String.valueOf(entry.getHeader().getServerId()));
        position.setBinlogFile(entry.getHeader().getLogfileName());
        position.setBinlogPos(entry.getHeader().getLogfileOffset());
        position.setTimestamp(entry.getHeader().getExecuteTime());
        // TODO: merge gtid_sets
        position.setGtids(entry.getHeader().getGtid());

        // Create DataItem based on entry type
        DataItem item = null;
        if (entry.getEntryType() == CanalEntry.EntryType.ROWDATA) {
            try {
                CanalEntry.RowChange rowChange = CanalEntry.RowChange.parseFrom(entry.getStoreValue());

                // Check if this is a DDL event
                if (rowChange.getIsDdl()) {
                    // This is a DDL event
                    DdlData ddlData = convertRowChangeToDdlData(entry, rowChange);
                    item = new DataItem.Ddl(ddlData, position, DATA_ORIGIN_NODE);
                } else {
                    // This is a DML event
                    return convertRowChangeToDmlData(entry, rowChange, position);
                }
            } catch (Exception e) {
                log.error("Error converting row data", e);
                item = DataItem.Begin.INSTANCE; // fallback
            }
        } else if (entry.getEntryType() == CanalEntry.EntryType.TRANSACTIONBEGIN) {
            item = DataItem.Begin.INSTANCE;
        } else if (entry.getEntryType() == CanalEntry.EntryType.TRANSACTIONEND) {
            item = new DataItem.Commit(position, DATA_ORIGIN_NODE, ""); // TODO: extract XID if available
        }

        if (item == null) {
            item = DataItem.Begin.INSTANCE;
        }
        return Arrays.asList(item);
    }

    /**
     * Convert CanalEntry.RowChange to RowData
     */
    private List<DataItem> convertRowChangeToDmlData(CanalEntry.Entry entry, CanalEntry.RowChange rowChange,
                    Position.MysqlCdc position) {
        String schema = entry.getHeader().getSchemaName();
        String table = entry.getHeader().getTableName();

        // Convert DmlType - using string for now
        DmlType dmlType;
        switch (rowChange.getEventType()) {
            case INSERT:
                dmlType = DmlType.INSERT;
                break;
            case UPDATE:
                dmlType = DmlType.UPDATE;
                break;
            case DELETE:
                dmlType = DmlType.DELETE;
                break;
            default:
                // TODO, should never happen
                dmlType = DmlType.INSERT;
                break;
        }

        List<DataItem> itemList = new ArrayList<>();
        for (CanalEntry.RowData canalRowData : rowChange.getRowDatasList()) {
            // Convert columns to Object maps
            Map<String, ColValue> before = new HashMap<>();
            Map<String, ColValue> after = new HashMap<>();

            // Convert before columns
            for (CanalEntry.Column column : canalRowData.getBeforeColumnsList()) {
                before.put(column.getName(), convertColumnToColValue(column));
            }

            // Convert after columns
            for (CanalEntry.Column column : canalRowData.getAfterColumnsList()) {
                after.put(column.getName(), convertColumnToColValue(column));
            }

            // Create a simple RowData with basic information
            DmlData dmlData = new DmlData();
            dmlData.setSchema(schema);
            dmlData.setTb(table);
            dmlData.setDmlType(dmlType);
            dmlData.setBefore(before);
            dmlData.setAfter(after);

            DataItem item = new DataItem.Dml(dmlData, position, DATA_ORIGIN_NODE);
            itemList.add(item);
        }

        // Note: We'll need to handle dmlType, before, and after properly later
        return itemList;
    }

    /**
     * Convert CanalEntry.Column to ColValue
     */
    private ColValue convertColumnToColValue(CanalEntry.Column column) {
        String value = column.getValue();
        String mysqlType = column.getMysqlType();
        int sqlType = column.getSqlType();
        long mallocSize = value != null ? value.length() : 0;

        return new ColValue(value, mysqlType, sqlType, mallocSize, column.getIsNull());
    }

    /**
     * Convert CanalEntry.RowChange to DdlData
     */
    private DdlData convertRowChangeToDdlData(CanalEntry.Entry entry, CanalEntry.RowChange rowChange) {
        String schema = entry.getHeader().getSchemaName();
        String query = rowChange.getDdlSchemaName(); // DDL SQL query

        // Determine DDL type based on EventType and SQL query analysis
        DdlType ddlType = determineDdlType(rowChange.getEventType(), query);

        // Create a simple DdlData with basic information
        DdlData ddlData = new DdlData();
        ddlData.setDefaultSchema(schema);
        ddlData.setQuery(query);
        ddlData.setDdlType(ddlType);
        ddlData.setDbType(DbType.MYSQL);

        return ddlData;
    }

    /**
     * Determine DDL type based on EventType and SQL query analysis
     */
    private DdlType determineDdlType(CanalEntry.EventType eventType, String query) {
        // First, try to determine from SQL query if available
        if (query != null && !query.trim().isEmpty()) {
            String upperQuery = query.trim().toUpperCase();

            // Analyze SQL query to determine DDL type
            if (upperQuery.startsWith("CREATE DATABASE")) {
                return DdlType.CREATE_DATABASE;
            } else if (upperQuery.startsWith("DROP DATABASE")) {
                return DdlType.DROP_DATABASE;
            } else if (upperQuery.startsWith("CREATE SCHEMA")) {
                return DdlType.CREATE_SCHEMA;
            } else if (upperQuery.startsWith("DROP SCHEMA")) {
                return DdlType.DROP_SCHEMA;
            } else if (upperQuery.startsWith("CREATE TABLE")) {
                return DdlType.CREATE_TABLE;
            } else if (upperQuery.startsWith("DROP TABLE")) {
                return DdlType.DROP_TABLE;
            } else if (upperQuery.startsWith("TRUNCATE TABLE")) {
                return DdlType.TRUNCATE_TABLE;
            } else if (upperQuery.startsWith("RENAME TABLE")) {
                return DdlType.RENAME_TABLE;
            } else if (upperQuery.startsWith("ALTER DATABASE")) {
                return DdlType.ALTER_DATABASE;
            } else if (upperQuery.startsWith("ALTER SCHEMA")) {
                return DdlType.ALTER_SCHEMA;
            } else if (upperQuery.startsWith("ALTER TABLE")) {
                return DdlType.ALTER_TABLE;
            } else if (upperQuery.startsWith("CREATE INDEX")) {
                return DdlType.CREATE_INDEX;
            } else if (upperQuery.startsWith("DROP INDEX")) {
                return DdlType.DROP_INDEX;
            }
        }

        // Fallback to EventType-based determination
        switch (eventType) {
            case CREATE:
                return DdlType.CREATE_TABLE;
            case ALTER:
                return DdlType.ALTER_TABLE;
            case ERASE:
                return DdlType.DROP_TABLE;
            case RENAME:
                return DdlType.RENAME_TABLE;
            case CINDEX:
                return DdlType.CREATE_INDEX;
            case DINDEX:
                return DdlType.DROP_INDEX;
            case QUERY:
                return DdlType.UNKNOWN;
            default:
                return DdlType.UNKNOWN;
        }
    }

    /**
     * Get the RingBufferQueue for external access
     */
    public RingBufferQueue<DataItem> getEntryQueue() {
        return entryQueue;
    }

    /**
     * Get queue statistics
     */
    public RingBufferQueue.QueueStats getQueueStats() {
        return entryQueue != null ? entryQueue.getStats() : null;
    }

    /**
     * 检查是否已初始化
     */
    @Override
    public boolean isInitialized() {
        return running;
    }

    /**
     * 获取统计信息
     */
    @Override
    public ExtractorStats getStats() {
        RingBufferQueue.QueueStats queueStats = entryQueue != null ? entryQueue.getStats() : null;
        if (queueStats != null) {
            return new ExtractorStats(
                    queueStats.getTotalProduced(),
                    queueStats.getTotalConsumed(),
                    queueStats.getDroppedEvents());
        }
        return new ExtractorStats(0, 0, 0);
    }

    @Override
    public void stop() {
        running = false;
        if (entryQueue != null) {
            entryQueue.publishEndOfStream();
            entryQueue.shutdown();
        }
        if (canalServer != null) {
            canalServer.stop();
        }
    }
}
