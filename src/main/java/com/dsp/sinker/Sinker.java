package com.dsp.sinker;

import com.dsp.common.data.DdlData;
import com.dsp.common.data.DataItem;
import com.dsp.common.data.DmlData;

import java.util.List;

public abstract class Sinker {
    public abstract void init();

    public abstract void sink(List<DataItem> entries);

    public abstract void sinkDdl(List<DdlData> entries);

    public abstract void sinkDml(List<DmlData> entries);

    public abstract void close();

    public abstract SinkStats getStats();

    public abstract boolean isInitialized();

    public static class SinkStats {
        private long totalSinked;
        private long insertSinked;
        private long updateSinked;
        private long deleteSinked;

        public SinkStats() {
        }

        public SinkStats(long totalSinked, long insertSinked, long updateSinked, long deleteSinked) {
            this.totalSinked = totalSinked;
            this.insertSinked = insertSinked;
            this.updateSinked = updateSinked;
            this.deleteSinked = deleteSinked;
        }

        public long getTotalSinked() {
            return totalSinked;
        }

        public long getInsertSinked() {
            return insertSinked;
        }

        public long getUpdateSinked() {
            return updateSinked;
        }

        public long getDeleteSinked() {
            return deleteSinked;
        }

        @Override
        public String toString() {
            return String.format("SinkStats{total=%d, insert=%d, update=%d, delete=%d}",
                    totalSinked, insertSinked, updateSinked, deleteSinked);
        }
    }
}
