package com.dsp.common.meta;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Table metadata information
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class TbInfo {

    private String db;
    private String schema;
    private String tb;
}