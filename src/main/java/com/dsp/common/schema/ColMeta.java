package com.dsp.common.schema;

import lombok.Data;

@Data
public class ColMeta {
    private String name;
    private int ordinalPosition;
    private String mysqlType;
    private int sqlType;
    private int length;
    private int precision;
    private int scale;
    private String charset;
    private String collation;
    private String comment;
    private String defaultValue;


    private boolean isPrimaryKey;
    private boolean isUniqueKey;
    private boolean isForeignKey;
    private boolean isNullable;
    private boolean isUnsigned;
    private boolean isIndex;
    private boolean isAutoIncrement;
    private boolean isGenerated;
}
