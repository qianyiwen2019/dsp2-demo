package com.dsp.sinker.converter;

import org.apache.commons.beanutils.ConversionException;
import org.apache.commons.beanutils.Converter;
import org.apache.commons.beanutils.converters.ArrayConverter;
import org.apache.commons.beanutils.converters.ByteConverter;

/**
 * After connecting to eromanga, byte type data needs to be specially processed. Try byte[] processing first
 *
 * @author charlie.ren 2023-12-16 04:32:08
 * @version 4.0.0
 */
public class ByteArrayConverter implements Converter {

    public static final Converter  SQL_BYTES = new ByteArrayConverter(null);
    private static final Converter converter = new ArrayConverter(byte[].class, new ByteConverter());

    protected final Object         defaultValue;
    protected final boolean        useDefault;

    public ByteArrayConverter(){
        this.defaultValue = null;
        this.useDefault = false;
    }

    public ByteArrayConverter(Object defaultValue){
        this.defaultValue = defaultValue;
        this.useDefault = true;
    }

    public Object convert(Class type, Object value) {
        if (value == null) {
            if (useDefault) {
                return (defaultValue);
            } else {
                throw new RuntimeException("No value specified");
            }
        }

        if (value instanceof byte[]) {
            return (value);
        }

        // canal store BLOB using ISO-8859-1
        if (value instanceof String) {
            try {
                return ((String) value).getBytes("ISO-8859-1");
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }

        return converter.convert(type, value); // byteConvertor to convert
    }

    public static byte[] convertColumnValueToBytes(String value) {
        if (value == null) {
            return null;
        }

        try {
            return value.getBytes("ISO-8859-1");
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}