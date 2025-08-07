package com.dsp.common.config;

import lombok.Data;
import java.util.List;
import java.util.Set;

import com.dsp.common.data.DmlType;

@Data
public class FilterConfig {
    // [{"schema":"db_1","tb":"tb_1"}, {"schema":"db_2","tb":"tb_2"}]
    private List<TbFilter> doTbs;
    // [{"schema":"db_3","tb":"tb_3"}, {"schema":"db_4","tb":"tb_4"}]
    private List<TbFilter> ignoreTbs;
    // [{"schema":"db_1","tb":"tb_1","ignore_cols":["f_2","f_3"]},{"schema":"db_2","tb":"tb_2","ignore_cols":["f_3"]}]
    private List<ColFilter> ignoreCols;
    // ["insert", "update", "delete"]
    private Set<DmlType> doDmls;

    /**
     * Table filter - used for do_tbs and ignore_tbs
     */
    @Data
    public static class TbFilter {
        private String db;
        private String schema;
        private String tb;

        // 默认构造函数，用于Jackson反序列化
        public TbFilter() {
        }

        public TbFilter(String db, String schema, String tb) {
            this.db = db;
            this.schema = schema;
            this.tb = tb;
        }
    }

    /**
     * Column filter - used for ignore_cols
     */
    @Data
    public static class ColFilter {
        private String db;
        private String schema;
        private String tb;
        private List<String> ignoreCols;
    }
}
