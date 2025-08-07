package com.dsp.pipeline;

import com.dsp.common.data.DataItem;
import com.lmax.disruptor.EventHandler;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.util.DaemonThreadFactory;

import lombok.Data;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * 高性能环形缓冲区队列
 * 基于Disruptor库实现，提供无锁、高性能的数据传输
 * 
 * @param <T> 队列中存储的数据类型
 */
@Slf4j
@Data
public class RingBufferQueue<T> {

    private final Disruptor<QueueEvent<T>> disruptor;
    private final RingBuffer<QueueEvent<T>> ringBuffer;
    private final int bufferSize;

    // 统计信息
    private final AtomicLong totalProduced = new AtomicLong(0);
    private final AtomicLong totalConsumed = new AtomicLong(0);
    private final AtomicLong droppedEvents = new AtomicLong(0);
    private final AtomicReference<Throwable> lastError = new AtomicReference<>();

    /**
     * 队列事件包装类
     */
    @Data
    public static class QueueEvent<T> {
        private T data;
        private long timestamp;
        private boolean isEndOfStream = false;
    }

    /**
     * 构造函数
     * 
     * @param bufferSize 缓冲区大小，必须是2的幂
     * @param consumer   消费者函数
     */
    public RingBufferQueue(int bufferSize, Consumer<T> consumer) {
        this.bufferSize = bufferSize;

        // 创建Disruptor
        this.disruptor = new Disruptor<>(
                QueueEvent::new,
                bufferSize,
                DaemonThreadFactory.INSTANCE);

        // 设置事件处理器
        this.disruptor.handleEventsWith(new EventHandler<QueueEvent<T>>() {
            @Override
            public void onEvent(QueueEvent<T> event, long sequence, boolean endOfBatch) throws Exception {
                try {
                    if (event.isEndOfStream()) {
                        log.info("Received end-of-stream signal");
                        totalConsumed.incrementAndGet();
                        return;
                    }

                    if (event.getData() != null) {
                        consumer.accept(event.getData());
                        totalConsumed.incrementAndGet();
                    }
                } catch (Exception e) {
                    log.error("Error processing event: {}", e.getMessage(), e);
                    lastError.set(e);
                }
            }
        });

        // 启动Disruptor
        this.ringBuffer = disruptor.start();

        log.info("RingBufferQueue initialized with buffer size: {}", bufferSize);
    }

    /**
     * 发布数据到队列
     * 
     * @param data 要发布的数据
     * @return 是否成功发布
     */
    public boolean publish(T data) {
        try {
            long sequence = ringBuffer.next();
            try {
                QueueEvent<T> event = ringBuffer.get(sequence);
                event.setData(data);

                System.out.println("11111111111111111111, publish data: " + data);

                event.setTimestamp(System.currentTimeMillis());
                event.setEndOfStream(false);
            } finally {
                ringBuffer.publish(sequence);
            }
            totalProduced.incrementAndGet();
            return true;
        } catch (Exception e) {
            log.error("Failed to publish data: {}", e.getMessage(), e);
            droppedEvents.incrementAndGet();
            lastError.set(e);
            return false;
        }
    }

    /**
     * 发布数据到队列
     * 
     * @param data 要发布的数据
     * @return 是否成功发布
     */
    public boolean publishList(List<T> dataList) {
        for (T data : dataList) {
            publish(data);
        }
        return true;
    }

    /**
     * 发布结束流信号
     */
    public void publishEndOfStream() {
        try {
            long sequence = ringBuffer.next();
            try {
                QueueEvent<T> event = ringBuffer.get(sequence);
                event.setData(null);
                event.setTimestamp(System.currentTimeMillis());
                event.setEndOfStream(true);
            } finally {
                ringBuffer.publish(sequence);
            }
            totalProduced.incrementAndGet();
            log.info("Published end-of-stream signal");
        } catch (Exception e) {
            log.error("Failed to publish end-of-stream signal: {}", e.getMessage(), e);
            lastError.set(e);
        }
    }

    /**
     * 获取队列统计信息
     */
    public QueueStats getStats() {
        return new QueueStats(
                totalProduced.get(),
                totalConsumed.get(),
                droppedEvents.get(),
                getRemainingCapacity(),
                lastError.get());
    }

    /**
     * 获取剩余容量
     */
    public long getRemainingCapacity() {
        return ringBuffer.remainingCapacity();
    }

    /**
     * 获取缓冲区大小
     */
    public int getBufferSize() {
        return bufferSize;
    }

    /**
     * 检查队列是否为空
     */
    public boolean isEmpty() {
        return totalProduced.get() == totalConsumed.get();
    }

    /**
     * 获取队列大小（已发布但未消费的事件数量）
     */
    public long size() {
        return totalProduced.get() - totalConsumed.get();
    }

    /**
     * 关闭队列
     */
    public void shutdown() {
        try {
            disruptor.shutdown();
            log.info("RingBufferQueue shutdown completed");
        } catch (Exception e) {
            log.error("Error during shutdown: {}", e.getMessage(), e);
        }
    }

    /**
     * 队列统计信息
     */
    @Data
    public static class QueueStats {
        private final long totalProduced;
        private final long totalConsumed;
        private final long droppedEvents;
        private final long remainingCapacity;
        private final Throwable lastError;

        public QueueStats(long totalProduced, long totalConsumed, long droppedEvents,
                long remainingCapacity, Throwable lastError) {
            this.totalProduced = totalProduced;
            this.totalConsumed = totalConsumed;
            this.droppedEvents = droppedEvents;
            this.remainingCapacity = remainingCapacity;
            this.lastError = lastError;
        }

        public double getUtilizationRate() {
            long totalCapacity = totalProduced + remainingCapacity;
            return totalCapacity > 0 ? (double) (totalProduced - totalConsumed) / totalCapacity : 0.0;
        }

        @Override
        public String toString() {
            return String.format(
                    "QueueStats{totalProduced=%d, totalConsumed=%d, droppedEvents=%d, " +
                            "remainingCapacity=%d, utilizationRate=%.2f%%}",
                    totalProduced, totalConsumed, droppedEvents, remainingCapacity,
                    getUtilizationRate() * 100);
        }
    }
}
