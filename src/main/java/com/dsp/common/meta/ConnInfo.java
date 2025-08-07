package com.dsp.common.meta;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Database connection configuration
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class ConnInfo {
    private String username;
    private String password;
    private String host;
    private int port;
    private String db;
    private String schema;
}