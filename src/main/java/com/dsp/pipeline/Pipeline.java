package com.dsp.pipeline;

import com.dsp.common.data.DdlData;
import com.dsp.common.data.DataItem;
import com.dsp.common.data.DmlData;
import com.dsp.common.meta.Position;
import com.dsp.extractor.Extractor;
import com.dsp.parallelizer.Parallelizer;
import com.dsp.processor.Router;

import lombok.Data;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Pipeline - 数据处理管道
 * 从RingBufferQueue中获取DataItem数据并进行处理
 */
@Slf4j
@Data
public class Pipeline {

    private RingBufferQueue<DataItem> entryQueue;
    private Extractor extractor;
    private Parallelizer parallelizer;
    private Router router;

    private final AtomicLong processedCount = new AtomicLong(0);
    private final AtomicLong insertCount = new AtomicLong(0);
    private final AtomicLong updateCount = new AtomicLong(0);
    private final AtomicLong deleteCount = new AtomicLong(0);
    private final AtomicLong transactionCount = new AtomicLong(0);

    private volatile boolean running = false;
    private int batchSize = 1000; // 默认批量大小
    private long batchTimeoutMs = 100; // 默认批量超时时间（毫秒）

    // 批量处理相关
    private final List<DataItem> batchBuffer = new ArrayList<>();
    private volatile long lastBatchTime = System.currentTimeMillis();
    private ScheduledExecutorService batchScheduler;
    private final AtomicBoolean batchProcessing = new AtomicBoolean(false);

    // 位置跟踪
    private Position lastReceivedPosition = null;
    private Position lastCommitPosition = null;

    /**
     * 数据下沉方法枚举
     */
    private enum SinkMethod {
        RAW,
        DDL,
        DML
    }

    /**
     * 构造函数
     */
    public Pipeline() {
    }

    /**
     * 启动处理器
     */
    public void start() {
        // 1. 启动 extractor 线程
        startExtractorThread();

        // 2. 启动 batchScheduler 线程
        startBatchScheduler();

        // 3. 启动 monitor 线程
        startMonitoringThread();

        running = true;
        log.info("Pipeline started");
    }

    /**
     * 停止处理器
     */
    public void stop() {
        running = false;

        extractor.stop();

        parallelizer.close();

        // 停止批量调度器
        if (batchScheduler != null) {
            batchScheduler.shutdown();
            try {
                if (!batchScheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                    batchScheduler.shutdownNow();
                }
            } catch (InterruptedException e) {
                batchScheduler.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

        // 处理剩余的批次
        processBatchIfNeeded(true);

        log.info("Pipeline stopped. Total processed: {}", processedCount.get());
    }

    /**
     * 处理单个DataItem
     * 
     * @param item DataItem
     */
    public void process(DataItem item) {
        try {
            processedCount.incrementAndGet();

            // 添加到批量缓冲区
            synchronized (batchBuffer) {

                // 路由数据
                if (router != null) {
                    if (item instanceof DataItem.Dml) {
                        DataItem.Dml dml = (DataItem.Dml) item;
                        DmlData routedDml = router.routeDml(dml.getData());
                        dml.setData(routedDml);
                    }
                }

                batchBuffer.add(item);

                // 如果达到批量大小，立即处理
                if (batchBuffer.size() >= batchSize) {
                    processBatchIfNeeded(false);
                }
            }

        } catch (Exception e) {
            log.error("Error processing item: {}", e.getMessage(), e);
        }
    }

    /**
     * 检查并处理批量数据
     * 
     * @param force 是否强制处理（用于停止时的最终处理）
     */
    private void processBatchIfNeeded(boolean force) {
        // 使用原子操作防止并发处理
        if (!batchProcessing.compareAndSet(false, true)) {
            return; // 已有其他线程在处理
        }

        try {
            synchronized (batchBuffer) {
                if (batchBuffer.isEmpty()) {
                    return;
                }

                // 检查是否需要处理：达到批量大小或强制处理或超时
                long currentTime = System.currentTimeMillis();
                boolean shouldProcess = force ||
                        batchBuffer.size() >= batchSize ||
                        (batchBuffer.size() > 0 && (currentTime - lastBatchTime) >= batchTimeoutMs);

                if (shouldProcess) {
                    if (parallelizer != null) {
                        try {
                            List<DataItem> batchToProcess = new ArrayList<>(batchBuffer);
                            processBatch(batchToProcess);
                            log.debug("Processed batch of {} entries", batchToProcess.size());
                        } catch (Exception e) {
                            log.error("Error processing batch: {}", e.getMessage(), e);
                        }
                    }

                    // 清空批次并更新时间
                    batchBuffer.clear();
                    lastBatchTime = currentTime;
                }
            }
        } finally {
            batchProcessing.set(false);
        }
    }

    /**
     * 检查两个 DataItem 是否属于相同类型和来源
     * 
     * @param item1 第一个项目
     * @param item2 第二个项目
     * @return 是否相同类型和来源
     */
    private boolean isSameType(DataItem item1, DataItem item2) {
        // 检查数据类型是否相同
        if (item1 instanceof DataItem.Ddl) {
            return item2 instanceof DataItem.Ddl;
        } else if (item1 instanceof DataItem.Dml) {
            return item2 instanceof DataItem.Dml;
        } else if (item1 instanceof DataItem.Begin) {
            // 由于已经过滤了 Begin，所有 item1 不可能为 Begin
            return true;
        } else if (item1 instanceof DataItem.Commit) {
            // Commit 之前必定有数据，而 item1 为 currentGroup.get(0)，不可能为 Commit
            return true;
        } else if (item1 instanceof DataItem.Heartbeat) {
            // Heartbeat 只用来推进位点，后续会和 Commit 一样被过滤掉，所以可以和任何类型相同
            return true;
        }
        return true;
    }

    /**
     * 处理批量数据
     * 
     * @param data 批量数据
     */
    private void processBatch(List<DataItem> data) {
        if (data.isEmpty()) {
            return;
        }

        // 按类型分组处理数据
        List<List<DataItem>> groupedData = groupByType(data);

        for (List<DataItem> group : groupedData) {
            if (group.isEmpty()) {
                continue;
            }

            SinkMethod sinkMethod = getSinkMethod(group);

            switch (sinkMethod) {
                case DDL:
                    sinkDdl(group);
                    break;
                case DML:
                    sinkDml(group);
                    break;
                case RAW:
                    parallelizer.sink(group);
                    break;
            }
        }
    }

    /**
     * 按类型对数据进行分组
     * 
     * @param data 原始数据
     * @return 分组后的数据
     */
    private List<List<DataItem>> groupByType(List<DataItem> data) {
        List<List<DataItem>> groupedData = new ArrayList<>();
        List<DataItem> currentGroup = new ArrayList<>();

        for (DataItem item : data) {
            if (item instanceof DataItem.Begin) {
                continue;
            }

            if (currentGroup.isEmpty() || isSameType(currentGroup.get(0), item)) {
                currentGroup.add(item);
            } else {
                // 类型不同，开始新组
                if (!currentGroup.isEmpty()) {
                    groupedData.add(new ArrayList<>(currentGroup));
                    currentGroup.clear();
                }
                currentGroup.add(item);
            }
        }

        // 添加最后一组
        if (!currentGroup.isEmpty()) {
            groupedData.add(currentGroup);
        }

        return groupedData;
    }

    /**
     * 获取下沉方法
     * 
     * @param data 数据列表
     * @return 下沉方法
     */
    private SinkMethod getSinkMethod(List<DataItem> data) {
        for (DataItem item : data) {
            if (item instanceof DataItem.Ddl) {
                return SinkMethod.DDL;
            } else if (item instanceof DataItem.Dml) {
                // 根据配置决定是 RAW 还是 DML
                return SinkMethod.DML;
            }
            // Begin, Commit, Heartbeat 继续检查下一个
        }
        return SinkMethod.RAW;
    }

    /**
     * 下沉 DML 数据
     * 
     * @param allData 所有数据
     */
    private void sinkDml(List<DataItem> allData) {
        FetchDmlResult result = fetchDml(allData);
        List<DmlData> dmlData = result.getDmlData();

        if (!dmlData.isEmpty()) {
            parallelizer.sinkDml(dmlData);
        }

        // 更新位置信息
        if (result.getLastReceivedPosition() != null) {
            lastReceivedPosition = result.getLastReceivedPosition();
        }
        if (result.getLastCommitPosition() != null) {
            lastCommitPosition = result.getLastCommitPosition();
        }
    }

    /**
     * 下沉 DDL 数据
     * 
     * @param allData 所有数据
     */
    private void sinkDdl(List<DataItem> allData) {
        FetchDdlResult result = fetchDdl(allData);
        List<DdlData> ddlData = result.getDdlData();

        if (!ddlData.isEmpty()) {
            parallelizer.sinkDdl(ddlData);
        }

        // 更新位置信息
        if (result.getLastReceivedPosition() != null) {
            lastReceivedPosition = result.getLastReceivedPosition();
        }
        if (result.getLastCommitPosition() != null) {
            lastCommitPosition = result.getLastCommitPosition();
        }
    }

    /**
     * 提取 DML 数据
     * 
     * @param data 原始数据
     * @return DML 提取结果
     */
    private FetchDmlResult fetchDml(List<DataItem> data) {
        List<DmlData> dmlData = new ArrayList<>();
        Position lastReceivedPosition = null;
        Position lastCommitPosition = null;

        for (DataItem item : data) {
            if (item instanceof DataItem.Commit || item instanceof DataItem.Heartbeat) {
                lastCommitPosition = item.getPosition();
                lastReceivedPosition = lastCommitPosition;
                continue;
            } else if (item instanceof DataItem.Dml) {
                DataItem.Dml dml = (DataItem.Dml) item;
                lastReceivedPosition = item.getPosition();
                dmlData.add(dml.getData());
            }
        }

        return new FetchDmlResult(dmlData, lastReceivedPosition, lastCommitPosition);
    }

    /**
     * 提取 DDL 数据
     * 
     * @param data 原始数据
     * @return DDL 提取结果
     */
    private FetchDdlResult fetchDdl(List<DataItem> data) {
        List<DdlData> ddlData = new ArrayList<>();
        Position lastReceivedPosition = null;
        Position lastCommitPosition = null;

        for (DataItem item : data) {
            if (item instanceof DataItem.Commit || item instanceof DataItem.Heartbeat) {
                lastCommitPosition = item.getPosition();
                lastReceivedPosition = lastCommitPosition;
                continue;
            } else if (item instanceof DataItem.Ddl) {
                DataItem.Ddl ddl = (DataItem.Ddl) item;
                lastCommitPosition = item.getPosition();
                lastReceivedPosition = lastCommitPosition;
                ddlData.add(ddl.getDdlData());
            }
        }

        return new FetchDdlResult(ddlData, lastReceivedPosition, lastCommitPosition);
    }

    private void startExtractorThread() {
        Thread extractorThread = new Thread(() -> {
            try {
                extractor.extract();
            } catch (Exception e) {
                log.error("Extractor error: {}", e.getMessage(), e);
            }
        }, "CanalExtractor");
        extractorThread.setDaemon(true);
        extractorThread.start();
    }

    /**
     * 启动批量调度器
     */
    private void startBatchScheduler() {
        batchScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "Pipeline-BatchScheduler");
            t.setDaemon(true);
            return t;
        });

        // 启动固定间隔的批量检查任务
        batchScheduler.scheduleAtFixedRate(() -> {
            if (running) {
                processBatchIfNeeded(false);
            }
        }, batchTimeoutMs, batchTimeoutMs, TimeUnit.MILLISECONDS);

        log.info("Batch scheduler started with {}ms interval", batchTimeoutMs);
    }

    /**
     * 启动监控线程
     */
    private void startMonitoringThread() {
        Thread monitorThread = new Thread(() -> {
            while (running) {
                try {
                    Thread.sleep(10000); // 每10秒输出一次统计信息
                    printStatistics();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }, "Pipeline-Monitor");
        monitorThread.setDaemon(true);
        monitorThread.start();
    }

    /**
     * 打印统计信息
     */
    public void printStatistics() {
        log.info("=== Pipeline Statistics ===");
        log.info("Total Processed: {}", processedCount.get());
        log.info("Insert Events: {}", insertCount.get());
        log.info("Update Events: {}", updateCount.get());
        log.info("Delete Events: {}", deleteCount.get());
        log.info("Transaction Events: {}", transactionCount.get());
        log.info("Last Received Position: {}", lastReceivedPosition);
        log.info("Last Commit Position: {}", lastCommitPosition);

        if (entryQueue != null) {
            RingBufferQueue.QueueStats queueStats = entryQueue.getStats();
            if (queueStats != null) {
                log.info("Queue Stats: {}", queueStats);
            }
        }

        if (parallelizer != null) {
            Parallelizer.SinkStats sinkStats = parallelizer.getStats();
            log.info("Parallelizer Stats: {}", sinkStats);
        }

        log.info("================================");
    }

    /**
     * 获取处理统计信息
     */
    public ProcessingStats getProcessingStats() {
        return new ProcessingStats(
                processedCount.get(),
                insertCount.get(),
                updateCount.get(),
                deleteCount.get(),
                transactionCount.get());
    }

    /**
     * 处理统计信息
     */
    @Data
    public static class ProcessingStats {
        private final long totalProcessed;
        private final long insertCount;
        private final long updateCount;
        private final long deleteCount;
        private final long transactionCount;

        public ProcessingStats(long totalProcessed, long insertCount, long updateCount,
                long deleteCount, long transactionCount) {
            this.totalProcessed = totalProcessed;
            this.insertCount = insertCount;
            this.updateCount = updateCount;
            this.deleteCount = deleteCount;
            this.transactionCount = transactionCount;
        }

        @Override
        public String toString() {
            return String.format(
                    "ProcessingStats{total=%d, insert=%d, update=%d, delete=%d, transaction=%d}",
                    totalProcessed, insertCount, updateCount, deleteCount, transactionCount);
        }
    }

    /**
     * DML 提取结果
     */
    @Data
    private static class FetchDmlResult {
        private final List<DmlData> dmlData;
        private final Position lastReceivedPosition;
        private final Position lastCommitPosition;

        public FetchDmlResult(List<DmlData> dmlData, Position lastReceivedPosition, Position lastCommitPosition) {
            this.dmlData = dmlData;
            this.lastReceivedPosition = lastReceivedPosition;
            this.lastCommitPosition = lastCommitPosition;
        }
    }

    /**
     * DDL 提取结果
     */
    @Data
    private static class FetchDdlResult {
        private final List<DdlData> ddlData;
        private final Position lastReceivedPosition;
        private final Position lastCommitPosition;

        public FetchDdlResult(List<DdlData> ddlData, Position lastReceivedPosition, Position lastCommitPosition) {
            this.ddlData = ddlData;
            this.lastReceivedPosition = lastReceivedPosition;
            this.lastCommitPosition = lastCommitPosition;
        }
    }
}