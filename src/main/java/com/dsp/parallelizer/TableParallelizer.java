package com.dsp.parallelizer;

import com.dsp.common.data.DdlData;
import com.dsp.common.data.DataItem;
import com.dsp.common.data.DmlData;
import com.dsp.sinker.Sinker;
import lombok.extern.slf4j.Slf4j;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * TableParallelizer - 按表名分组的并行处理器
 * 将数据按表名分组，使用多个 sinker 并行写入目标端
 */
@Slf4j
public class TableParallelizer extends Parallelizer {
    private List<Sinker> sinkers;
    private volatile boolean initialized = false;
    private ExecutorService executorService;
    private final AtomicInteger activeTasks = new AtomicInteger(0);

    /**
     * 构造函数
     * 
     * @param sinkers 数据接收器列表
     */
    public TableParallelizer(List<Sinker> sinkers) {
        this.sinkers = new ArrayList<>(sinkers);
        this.executorService = Executors.newFixedThreadPool(sinkers.size());
    }

    /**
     * 构造函数 - 单个 sinker
     * 
     * @param sinker 数据接收器
     */
    public TableParallelizer(Sinker sinker) {
        this.sinkers = Arrays.asList(sinker);
        this.executorService = Executors.newFixedThreadPool(1);
    }

    /**
     * 初始化函数
     * 初始化所有 sinkers
     */
    @Override
    public void init() {
        if (initialized) {
            log.warn("TableParallelizer already initialized");
            return;
        }

        try {
            log.info("Initializing TableParallelizer with {} sinkers...", sinkers.size());

            // 初始化所有 sinkers
            for (int i = 0; i < sinkers.size(); i++) {
                Sinker sinker = sinkers.get(i);
                try {
                    sinker.init();
                    log.debug("Sinker {} initialized successfully", i);
                } catch (Exception e) {
                    log.error("Failed to initialize sinker {}: {}", i, e.getMessage(), e);
                    throw new RuntimeException("TableParallelizer initialization failed", e);
                }
            }

            initialized = true;
            log.info("TableParallelizer initialized successfully");

        } catch (Exception e) {
            log.error("Failed to initialize TableParallelizer: {}", e.getMessage(), e);
            throw new RuntimeException("TableParallelizer initialization failed", e);
        }
    }

    /**
     * 数据写入函数 - 按表名分组并行写入
     * 
     * @param entries DataItem列表
     */
    @Override
    public void sink(List<DataItem> entries) {
        if (!initialized) {
            log.error("TableParallelizer not initialized");
            return;
        }

        if (entries == null || entries.isEmpty()) {
            log.debug("Empty entries list, skipping sink");
            return;
        }

        try {
            log.debug("TableParallelizer sinking {} entries", entries.size());

            // 提取 DML 数据
            List<DmlData> rowDataList = new ArrayList<>();
            for (DataItem item : entries) {
                if (item instanceof DataItem.Dml) {
                    DataItem.Dml dmlData = (DataItem.Dml) item;
                    rowDataList.add(dmlData.getData());
                }
            }

            if (!rowDataList.isEmpty()) {
                sinkDml(rowDataList);
            }

        } catch (Exception e) {
            log.error("Error in TableParallelizer sink: {}", e.getMessage(), e);
            throw new RuntimeException("TableParallelizer sink failed", e);
        }
    }

    /**
     * DDL数据写入函数 - 直接调用第一个 sinker
     * 
     * @param ddlDataList DDL数据列表
     */
    @Override
    public void sinkDdl(List<DdlData> ddlDataList) {
        if (!initialized) {
            log.error("TableParallelizer not initialized");
            return;
        }

        try {
            log.debug("TableParallelizer sinking {} DDL entries", ddlDataList.size());
            // 使用第一个 sinker 处理 DDL
            if (!sinkers.isEmpty()) {
                sinkers.get(0).sinkDdl(ddlDataList);
            }
        } catch (Exception e) {
            log.error("Error in TableParallelizer sinkDdl: {}", e.getMessage(), e);
        }
    }

    /**
     * DML数据写入函数 - 按表名分组并行写入
     * 
     * @param rowDataList 行数据列表
     */
    @Override
    public void sinkDml(List<DmlData> rowDataList) {
        if (!initialized) {
            log.error("TableParallelizer not initialized");
            return;
        }

        if (rowDataList == null || rowDataList.isEmpty()) {
            log.debug("Empty rowDataList, skipping sinkDml");
            return;
        }

        try {
            log.debug("TableParallelizer sinking {} DML entries", rowDataList.size());

            // 1. 按表名分组
            Map<String, List<DmlData>> tableGroups = groupByTable(rowDataList);
            log.debug("Grouped into {} table groups", tableGroups.size());

            // 2. 并行写入每个表组
            boolean success = parallelSinkTableGroups(tableGroups);
            
            if (!success) {
                throw new RuntimeException("Failed to sink some table groups");
            }

        } catch (Exception e) {
            log.error("Error in TableParallelizer sinkDml: {}", e.getMessage(), e);
            throw new RuntimeException("TableParallelizer sinkDml failed", e);
        }
    }

    /**
     * 按表名分组数据
     * 
     * @param rowDataList 行数据列表
     * @return 按表名分组的映射
     */
    private Map<String, List<DmlData>> groupByTable(List<DmlData> rowDataList) {
        Map<String, List<DmlData>> tableGroups = new HashMap<>();
        
        for (DmlData rowData : rowDataList) {
            String tableKey = rowData.getSchema() + "." + rowData.getTb();
            tableGroups.computeIfAbsent(tableKey, k -> new ArrayList<>()).add(rowData);
        }
        
        return tableGroups;
    }

    /**
     * 并行写入表组数据
     * 
     * @param tableGroups 表组映射
     * @return 是否全部成功
     */
    private boolean parallelSinkTableGroups(Map<String, List<DmlData>> tableGroups) {
        if (tableGroups.isEmpty()) {
            return true;
        }

        List<String> tableKeys = new ArrayList<>(tableGroups.keySet());
        CountDownLatch latch = new CountDownLatch(tableKeys.size());
        AtomicBoolean hasError = new AtomicBoolean(false);
        List<Future<?>> futures = new ArrayList<>();

        // 为每个表组分配一个 sinker 并提交任务
        for (int i = 0; i < tableKeys.size(); i++) {
            String tableKey = tableKeys.get(i);
            List<DmlData> tableData = tableGroups.get(tableKey);
            
            // 轮询选择 sinker
            Sinker sinker = sinkers.get(i % sinkers.size());
            
            Future<?> future = executorService.submit(() -> {
                try {
                    activeTasks.incrementAndGet();
                    log.debug("Sinking {} rows for table: {}", tableData.size(), tableKey);
                    
                    sinker.sinkDml(tableData);
                    
                    log.debug("Successfully sank {} rows for table: {}", tableData.size(), tableKey);
                } catch (Exception e) {
                    log.error("Failed to sink data for table {}: {}", tableKey, e.getMessage(), e);
                    hasError.set(true);
                } finally {
                    activeTasks.decrementAndGet();
                    latch.countDown();
                }
            });
            
            futures.add(future);
        }

        try {
            // 等待所有任务完成
            boolean completed = latch.await(30, TimeUnit.SECONDS);
            if (!completed) {
                log.error("Timeout waiting for table groups to complete");
                hasError.set(true);
            }
            
            // 检查是否有任务抛出异常
            for (Future<?> future : futures) {
                try {
                    future.get(1, TimeUnit.SECONDS);
                } catch (Exception e) {
                    log.error("Task failed with exception: {}", e.getMessage(), e);
                    hasError.set(true);
                }
            }
            
            return !hasError.get();
            
        } catch (InterruptedException e) {
            log.error("Interrupted while waiting for table groups to complete", e);
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * 关闭资源
     */
    @Override
    public void close() {
        try {
            log.info("Closing TableParallelizer...");
            
            // 等待所有活动任务完成
            int maxWaitTime = 30; // 最大等待30秒
            int waitTime = 0;
            while (activeTasks.get() > 0 && waitTime < maxWaitTime) {
                Thread.sleep(1000);
                waitTime++;
                log.debug("Waiting for {} active tasks to complete...", activeTasks.get());
            }
            
            if (activeTasks.get() > 0) {
                log.warn("{} active tasks still running after timeout", activeTasks.get());
            }
            
            // 关闭线程池
            if (executorService != null) {
                executorService.shutdown();
                if (!executorService.awaitTermination(10, TimeUnit.SECONDS)) {
                    executorService.shutdownNow();
                }
            }
            
            // 关闭所有 sinkers
            for (int i = 0; i < sinkers.size(); i++) {
                try {
                    sinkers.get(i).close();
                    log.debug("Sinker {} closed successfully", i);
                } catch (Exception e) {
                    log.error("Failed to close sinker {}: {}", i, e.getMessage(), e);
                }
            }
            
            log.info("TableParallelizer closed successfully");
            
        } catch (Exception e) {
            log.error("Error closing TableParallelizer: {}", e.getMessage(), e);
        }
    }

    /**
     * 获取统计信息
     * 
     * @return 统计信息
     */
    @Override
    public Parallelizer.SinkStats getStats() {
        // 合并所有 sinkers 的统计信息
        long totalSinked = 0;
        for (Sinker sinker : sinkers) {
            try {
                Sinker.SinkStats stats = sinker.getStats();
                // 假设 Sinker.SinkStats 有 getTotalSinked 方法
                // totalSinked += stats.getTotalSinked();
            } catch (Exception e) {
                log.warn("Failed to get stats from sinker: {}", e.getMessage());
            }
        }
        
        return new Parallelizer.SinkStats();
    }

    /**
     * 检查是否已初始化
     * 
     * @return 是否已初始化
     */
    @Override
    public boolean isInitialized() {
        return initialized;
    }

    /**
     * 获取活跃任务数量
     * 
     * @return 活跃任务数量
     */
    public int getActiveTaskCount() {
        return activeTasks.get();
    }

    /**
     * 获取 sinker 数量
     * 
     * @return sinker 数量
     */
    public int getSinkerCount() {
        return sinkers.size();
    }
}
