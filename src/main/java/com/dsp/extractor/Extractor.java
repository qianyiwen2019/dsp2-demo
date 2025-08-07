package com.dsp.extractor;

public abstract class Extractor {
    public abstract void init();

    public abstract void extract();

    public abstract void stop();

    public abstract ExtractorStats getStats();

    public abstract boolean isInitialized();

    public static class ExtractorStats {
        private long totalExtracted;
        private long totalProcessed;
        private long totalErrors;

        public ExtractorStats() {
        }

        public ExtractorStats(long totalExtracted, long totalProcessed, long totalErrors) {
            this.totalExtracted = totalExtracted;
            this.totalProcessed = totalProcessed;
            this.totalErrors = totalErrors;
        }

        public long getTotalExtracted() {
            return totalExtracted;
        }

        public long getTotalProcessed() {
            return totalProcessed;
        }

        public long getTotalErrors() {
            return totalErrors;
        }

        @Override
        public String toString() {
            return String.format("ExtractorStats{extracted=%d, processed=%d, errors=%d}",
                    totalExtracted, totalProcessed, totalErrors);
        }
    }
}
