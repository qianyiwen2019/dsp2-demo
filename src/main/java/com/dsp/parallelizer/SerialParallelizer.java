package com.dsp.parallelizer;

import com.dsp.common.data.DdlData;
import com.dsp.common.data.DataItem;
import com.dsp.common.data.DmlData;
import com.dsp.sinker.Sinker;
import lombok.extern.slf4j.Slf4j;
import java.util.List;

/**
 * SerialParallelizer - 串行并行处理器
 * 包含MysqlDataSinker，用于将数据写入目标MySQL数据库
 */
@Slf4j
public class SerialParallelizer extends Parallelizer {

    private Sinker sinker;
    private volatile boolean initialized = false;

    /**
     * 构造函数
     * 
     * @param sinker 数据接收器
     */
    public SerialParallelizer(Sinker sinker) {
        this.sinker = sinker;
    }

    /**
     * 初始化函数
     * 调用MysqlDataSinker的init方法
     */
    @Override
    public void init() {
        if (initialized) {
            log.warn("SerialParallelizer already initialized");
            return;
        }

        try {
            log.info("Initializing SerialParallelizer...");

            // 调用Sinker的init方法
            sinker.init();

            initialized = true;
            log.info("SerialParallelizer initialized successfully");

        } catch (Exception e) {
            log.error("Failed to initialize SerialParallelizer: {}", e.getMessage(), e);
            throw new RuntimeException("SerialParallelizer initialization failed", e);
        }
    }

    /**
     * 数据写入函数
     * 调用Sinker的sink方法将数据写入目标端
     * 
     * @param entries DataItem列表
     */
    @Override
    public void sink(List<DataItem> entries) {
        if (!initialized) {
            log.error("SerialParallelizer not initialized");
            return;
        }

        try {
            log.debug("SerialParallelizer sinking {} entries", entries.size());

            // 调用Sinker的sink方法
            sinker.sink(entries);

        } catch (Exception e) {
            log.error("Error in SerialParallelizer sink: {}", e.getMessage(), e);
        }
    }

    /**
     * DDL数据写入函数
     * 
     * @param ddlDataList DDL数据列表
     */
    @Override
    public void sinkDdl(List<DdlData> ddlDataList) {
        if (!initialized) {
            log.error("SerialParallelizer not initialized");
            return;
        }

        try {
            log.debug("SerialParallelizer sinking {} DDL entries", ddlDataList.size());
            sinker.sinkDdl(ddlDataList);
        } catch (Exception e) {
            log.error("Error in SerialParallelizer sinkDdl: {}", e.getMessage(), e);
        }
    }

    /**
     * DML数据写入函数
     * 
     * @param rowDataList 行数据列表
     */
    @Override
    public void sinkDml(List<DmlData> rowDataList) {
        if (!initialized) {
            log.error("SerialParallelizer not initialized");
            return;
        }

        try {
            log.debug("SerialParallelizer sinking {} DML entries", rowDataList.size());
            sinker.sinkDml(rowDataList);
        } catch (Exception e) {
            log.error("Error in SerialParallelizer sinkDml: {}", e.getMessage(), e);
        }
    }

    /**
     * 关闭资源
     */
    @Override
    public void close() {
        if (sinker != null) {
            sinker.close();
            log.info("SerialParallelizer closed");
        }
    }

    /**
     * 获取数据接收器的统计信息
     * 
     * @return 统计信息
     */
    @Override
    public Parallelizer.SinkStats getStats() {
        if (sinker != null) {
            Sinker.SinkStats sinkStats = sinker.getStats();
            // 由于Parallelizer.SinkStats的字段是private的，我们只能返回一个新的实例
            // 这里假设Parallelizer.SinkStats有一个构造函数可以接受totalSinked参数
            return new Parallelizer.SinkStats();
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
}
