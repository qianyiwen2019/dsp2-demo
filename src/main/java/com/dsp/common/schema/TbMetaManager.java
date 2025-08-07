package com.dsp.common.schema;

import com.dsp.common.data.DdlData;

public abstract class TbMetaManager {
    abstract TbMeta getTbMeta(String schema, String tb);
    abstract void invalidateCacheByDdlData(DdlData ddlData);    
    abstract void invalidateCache(String schema, String tb);
}
