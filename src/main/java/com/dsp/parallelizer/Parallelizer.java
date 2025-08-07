package com.dsp.parallelizer;

import com.dsp.common.data.DdlData;
import com.dsp.common.data.DataItem;
import com.dsp.common.data.DmlData;

import java.util.List;

public abstract class Parallelizer {
    public abstract void init();

    public abstract void sink(List<DataItem> entries);

    public abstract void sinkDdl(List<DdlData> entries);

    public abstract void sinkDml(List<DmlData> entries);

    public abstract void close();

    public abstract SinkStats getStats();

    public abstract boolean isInitialized();

    public static class SinkStats {
        private long totalSinked;
    }
}
