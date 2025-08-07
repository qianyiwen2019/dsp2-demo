package com.dsp.common.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.DeserializationFeature;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;

/**
 * Configuration loader for loading TaskConfig from JSON files
 */
public class ConfigLoader {

    private static final ObjectMapper objectMapper = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    /**
     * Load configuration from file path
     * 
     * @param filePath Configuration file path
     * @return TaskConfig object
     * @throws IOException if file reading fails
     */
    public static TaskConfig loadFromFile(String filePath) throws IOException {
        File file = new File(filePath);
        TaskConfig config = objectMapper.readValue(file, TaskConfig.class);
        return config;
    }

    /**
     * Load configuration from input stream
     * 
     * @param inputStream Input stream
     * @return TaskConfig object
     * @throws IOException if stream reading fails
     */
    public static TaskConfig loadFromStream(InputStream inputStream) throws IOException {
        TaskConfig config = objectMapper.readValue(inputStream, TaskConfig.class);
        return config;
    }

    /**
     * Load configuration from JSON string
     * 
     * @param jsonString JSON string
     * @return TaskConfig object
     * @throws IOException if JSON parsing fails
     */
    public static TaskConfig loadFromString(String jsonString) throws IOException {
        TaskConfig config = objectMapper.readValue(jsonString, TaskConfig.class);
        return config;
    }

    /**
     * Convert TaskConfig object to JSON string
     * 
     * @param config TaskConfig object
     * @return JSON string
     * @throws IOException if serialization fails
     */
    public static String toJsonString(TaskConfig config) throws IOException {
        return objectMapper.writeValueAsString(config);
    }

    /**
     * Save TaskConfig object to file
     * 
     * @param config   TaskConfig object
     * @param filePath File path
     * @throws IOException if file writing fails
     */
    public static void saveToFile(TaskConfig config, String filePath) throws IOException {
        objectMapper.writeValue(new File(filePath), config);
    }
}