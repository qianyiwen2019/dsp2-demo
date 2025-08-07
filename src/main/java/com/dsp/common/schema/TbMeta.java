package com.dsp.common.schema;

import java.util.List;

import lombok.Data;

/**
 * RdbTbMeta class - represents table metadata
 */
@Data
public class TbMeta {
    private String schema;
    private String tb;
    private List<ColMeta> allCols;
    private List<List<ColMeta>> uniqueKeyCols;
    private List<ColMeta> primaryKeyCols;
    private List<String> idCols; // Primary key column names
} 
