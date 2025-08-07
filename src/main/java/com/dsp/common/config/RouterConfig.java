package com.dsp.common.config;

import java.util.Map;
import lombok.Data;

@Data
public class RouterConfig {
    private Map<String, String> schemaMap;
    private Map<String, String> tbMap;
    private Map<String, Map<String, String>> colMap;
    private Map<String, String> topicMap;
}
