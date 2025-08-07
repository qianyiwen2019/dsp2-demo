package com.dsp.processor;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import com.dsp.common.config.RouterConfig;
import com.dsp.common.data.ColValue;
import com.dsp.common.data.DmlData;
import com.dsp.common.meta.TbInfo;
import com.fasterxml.jackson.databind.ObjectMapper;

public class Router {
    private Map<String, String> schemaMap;
    private Map<TbInfo, TbInfo> tbMap;
    private Map<TbInfo, Map<String, String>> colMap;
    private Map<TbInfo, String> topicMap;

    private static final ObjectMapper objectMapper = new ObjectMapper();

    public Router() {
        schemaMap = new HashMap<>();
        tbMap = new HashMap<>();
        colMap = new HashMap<>();
        topicMap = new HashMap<>();
    }

    /**
     * Constructor
     */
    public Router(RouterConfig config) {
        schemaMap = config.getSchemaMap();
        tbMap = new HashMap<>();
        colMap = new HashMap<>();
        topicMap = new HashMap<>();

        if (config.getTbMap() != null) {
            for (Map.Entry<String, String> entry : config.getTbMap().entrySet()) {
                try {
                    TbInfo key = objectMapper.readValue(entry.getKey(), TbInfo.class);
                    TbInfo value = objectMapper.readValue(entry.getValue(), TbInfo.class);
                    tbMap.put(key, value);
                } catch (Exception e) {
                    // Skip invalid entries
                }
            }
        }

        if (config.getColMap() != null) {
            for (Map.Entry<String, Map<String, String>> entry : config.getColMap().entrySet()) {
                try {
                    TbInfo key = objectMapper.readValue(entry.getKey(), TbInfo.class);
                    colMap.put(key, entry.getValue());
                } catch (Exception e) {
                    // Skip invalid entries
                }
            }
        }

        if (config.getTopicMap() != null) {
            for (Map.Entry<String, String> entry : config.getTopicMap().entrySet()) {
                try {
                    TbInfo key = objectMapper.readValue(entry.getKey(), TbInfo.class);
                    topicMap.put(key, entry.getValue());
                } catch (Exception e) {
                    // Skip invalid entries
                }
            }
        }
    }

    /**
     * Get mapped schema name
     * 
     * @param schema The source schema
     * @return The destination schema or original if no mapping exists
     */
    public String getSchemaMap(String schema) {
        if (schemaMap == null) {
            return null;
        }
        return schemaMap.getOrDefault(schema, schema);
    }

    /**
     * Get mapped table name
     * 
     * @param schema The source schema
     * @param tb     The source table
     * @return Tuple of (dst_schema, dst_tb)
     */
    public TbInfo getTbMap(String schema, String tb) {
        if (tbMap == null) {
            return null;
        }

        // Check for exact table mapping
        TbInfo srcTbInfo = new TbInfo(null, schema, tb);
        TbInfo dstTbInfo = tbMap.getOrDefault(srcTbInfo, null);
        if (dstTbInfo != null) {
            return dstTbInfo;
        }

        // Check for schema mapping
        String dstSchema = getSchemaMap(schema);
        if (dstSchema != null) {
            return new TbInfo(null, dstSchema, tb);
        }

        return null;
    }

    /**
     * Get column mapping for a table
     * 
     * @param schema The source schema
     * @param tb     The source table
     * @return Optional column mapping
     */
    public Optional<Map<String, String>> getColMap(String schema, String tb) {
        TbInfo key = new TbInfo(null, schema, tb);
        return Optional.ofNullable(colMap.getOrDefault(key, null));
    }

    /**
     * Get topic for a table
     * 
     * @param schema The source schema
     * @param tb     The source table
     * @return The topic name
     */
    public String getTopic(String schema, String tb) {
        if (topicMap == null) {
            return null;
        }
        TbInfo key = new TbInfo(null, schema, tb);
        return topicMap.getOrDefault(key, null);
    }

    /**
     * Create a reverse router (swap source and destination mappings)
     * 
     * @return The reverse router
     */
    public Router reverse() {
        Router reverseRouter = new Router();
        reverseRouter.schemaMap = schemaMap.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getValue, Map.Entry::getKey));
        reverseRouter.tbMap = tbMap.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getValue, Map.Entry::getKey));
        // For colMap and topicMap, we can't simply swap since types don't match
        // Just copy the original maps for now
        reverseRouter.colMap = new HashMap<>(colMap);
        reverseRouter.topicMap = new HashMap<>(topicMap);
        return reverseRouter;
    }

    /**
     * Route row data according to mappings
     * 
     * @param dmlData The original row data
     * @return The routed row data
     */
    public DmlData routeDml(DmlData dmlData) {
        // Table mapping
        String schema = dmlData.getSchema();
        String tb = dmlData.getTb();
        TbInfo dstTable = getTbMap(schema, tb);

        DmlData dstDmlData = new DmlData(
                dstTable.getSchema(),
                dstTable.getTb(),
                dmlData.getDmlType(),
                        dmlData.getBefore(),
                dmlData.getAfter());

        // Column mapping
        Optional<Map<String, String>> colMapping = getColMap(schema, tb);
        if (colMapping.isPresent()) {
            Map<String, String> mapping = colMapping.get();

            // Route before values
            if (dmlData.getBefore() != null) {
                Map<String, ColValue> routedBefore = routeColValues(dmlData.getBefore(), mapping);
                dstDmlData.setBefore(routedBefore);
            }

            // Route after values
            if (dmlData.getAfter() != null) {
                Map<String, ColValue> routedAfter = routeColValues(dmlData.getAfter(), mapping);
                dstDmlData.setAfter(routedAfter);
            }
        }

        return dstDmlData;
    }

    /**
     * Route column values according to mapping
     * 
     * @param colValues The original column values
     * @param mapping   The column mapping
     * @return The routed column values
     */
    private Map<String, ColValue> routeColValues(Map<String, ColValue> colValues, Map<String, String> mapping) {
        Map<String, ColValue> newColValues = new HashMap<>();

        for (Map.Entry<String, ColValue> entry : colValues.entrySet()) {
            String srcCol = entry.getKey();
            ColValue colValue = entry.getValue();

            String dstCol = mapping.get(srcCol);
            if (dstCol != null) {
                newColValues.put(dstCol, colValue);
            } else {
                newColValues.put(srcCol, colValue);
            }
        }

        return newColValues;
    }
}
