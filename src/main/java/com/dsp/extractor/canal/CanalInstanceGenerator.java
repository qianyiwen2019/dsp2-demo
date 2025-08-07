package com.dsp.extractor.canal;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import com.alibaba.otter.canal.instance.core.CanalInstance;
import com.alibaba.otter.canal.instance.manager.model.Canal;
import com.alibaba.otter.canal.instance.manager.model.CanalParameter;
import com.alibaba.otter.canal.parse.CanalEventParser;
import com.alibaba.otter.canal.parse.ha.CanalHAController;
import com.alibaba.otter.canal.parse.inbound.mysql.MysqlEventParser;
import com.alibaba.otter.canal.instance.manager.CanalInstanceWithManager;
import com.dsp.common.config.ExtractorConfig;
import com.dsp.common.config.FilterConfig;
import com.dsp.common.config.FilterConfig.TbFilter;
import com.dsp.common.meta.ConnInfo;
import com.google.common.collect.Lists;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class CanalInstanceGenerator implements com.alibaba.otter.canal.instance.core.CanalInstanceGenerator {

    private ExtractorConfig.MysqlCanalCdc extractorConfig;
    private FilterConfig filterConfig;

    private final int HEARTBEAT_INTERVAL = 15;

    private final int HEARTBEAT_TIMEOUT_INTERVAL = 60 * 2;

    public CanalInstanceGenerator(ExtractorConfig.MysqlCanalCdc extractorConfig, FilterConfig filterConfig) {
        this.extractorConfig = extractorConfig;
        this.filterConfig = filterConfig;
    }

    @Override
    public CanalInstance generate(String destination) {

        ConnInfo connInfo = extractorConfig.getConnInfo();

        Canal canal = new Canal();
        canal.setId(1L);
        canal.setName(destination);

        CanalParameter parameter = new CanalParameter();
        parameter.setHaMode(CanalParameter.HAMode.HEARTBEAT);

        parameter.setSourcingType(CanalParameter.SourcingType.MYSQL);
        parameter.setSlaveId(extractorConfig.getSlaveId());
        parameter.setDbUsername(connInfo.getUsername());
        parameter.setDbPassword(connInfo.getPassword());

        parameter.setMemoryStorageRawEntry(false);
        parameter.setIndexMode(CanalParameter.IndexMode.MEMORY);
        parameter.setMetaMode(CanalParameter.MetaMode.MEMORY);
        parameter.setStorageMode(CanalParameter.StorageMode.MEMORY);

        parameter.setMemoryStorageBufferSize(extractorConfig.getMemoryStorageBufferSize());
        parameter.setTransactionSize(extractorConfig.getTransactionSize());

        // filter table error when canal encounter parse error: column size is not match
        // for table
        parameter.setFilterTableError(extractorConfig.isFilterTableError());

        parameter.setDbAddresses(
                List.of(new InetSocketAddress(connInfo.getHost(), connInfo.getPort())));

        var position = extractorConfig.getStartPosition();
        if (Objects.nonNull(position)) {
            if (StringUtils.isNotBlank(position.getBinlogFile())) {
                parameter.setMasterLogfileName(position.getBinlogFile());
            }
            if (Objects.nonNull(position.getBinlogPos())) {
                try {
                    parameter.setMasterLogfileOffest(position.getBinlogPos());
                } catch (NumberFormatException e) {
                    log.error("parse position error, details: ", e);
                    throw e;
                }
            }
            if (Objects.nonNull(position.getTimestamp())) {
                parameter.setMasterTimestamp(position.getTimestamp());
            }
        }

        parameter.setDefaultConnectionTimeoutInSeconds(extractorConfig.getDefaultConnectionTimeoutInSeconds());
        parameter.setConnectionCharset(StandardCharsets.UTF_8.name());
        parameter.setReceiveBufferSize(extractorConfig.getReceiveBufferSize());
        parameter.setSendBufferSize(extractorConfig.getSendBufferSize());

        parameter.setDetectingEnable(extractorConfig.isEnableHeartBeat());
        String detectingSQL = extractorConfig.getDetectingSQL();
        if (Objects.isNull(detectingSQL)) {
            log.warn("detectingSQL in template is null, the heartbeat may be not work, pls check");
        }
        parameter.setDetectingSQL(detectingSQL);
        parameter.setHeartbeatHaEnable(extractorConfig.isEnableHeartBeat());
        parameter.setDetectingIntervalInSeconds(HEARTBEAT_INTERVAL);

        // Set black filter (ignore tables)
        List<TbFilter> blackFilterList = filterConfig.getIgnoreTbs();
        if (blackFilterList == null) {
            blackFilterList = Lists.newArrayList();
        }
        // Add system schemas to black list
        blackFilterList.addAll(Arrays.asList(new TbFilter("", "mysql", ".*"),
                new TbFilter("", "information_schema", ".*"),
                new TbFilter("", "performance_schema", ".*")));

        parameter.setBlackFilter(buildFilterString(blackFilterList));
        canal.setCanalParameter(parameter);

        // Set white filter (do tables)
        List<TbFilter> whiteFilterList = filterConfig.getDoTbs();
        if (whiteFilterList == null) {
            whiteFilterList = Lists.newArrayList();
        }
        whiteFilterList.add(new TbFilter("", "retl", ".*"));

        String whiteFilter = buildFilterString(whiteFilterList);

        return new CanalInstanceWithManager(canal, whiteFilter) {
            protected void startEventParserInternal(CanalEventParser parser, boolean isGroup) {
                super.startEventParserInternal(parser, isGroup);

                if (eventParser instanceof MysqlEventParser mysqlEventParser) {
                    ((MysqlEventParser) eventParser).setSupportBinlogFormats("ROW");
                    ((MysqlEventParser) eventParser).setSupportBinlogImages("FULL");

                    mysqlEventParser.setParallel(true);
                    mysqlEventParser.setParallelBufferSize(16384);
                    int cpuCoreNum = Runtime.getRuntime().availableProcessors();
                    // 70% cpu use to parse event
                    if (cpuCoreNum <= 2) {
                        mysqlEventParser.setParallelThreadSize(2);
                    } else {
                        // 70% cpu use to parse event
                        mysqlEventParser.setParallelThreadSize(cpuCoreNum * 70 / 100);
                    }

                    CanalHAController haController = mysqlEventParser.getHaController();
                    if (!haController.isStart()) {
                        haController.start();
                    }
                }
            }

            @Override
            protected void initAlarmHandler() {
                // TODO: Implement alarm handler when CanalExceptionHandler is available
                this.alarmHandler = new CanalExceptionHandler();
            }
        };
    }

    /**
     * Build filter string from TbFilter list
     */
    private String buildFilterString(List<TbFilter> filterList) {
        if (CollectionUtils.isEmpty(filterList)) {
            return "";
        }
        return filterList.stream()
                .filter(i -> !StringUtils.isAnyEmpty(i.getSchema(), i.getTb()))
                .map(i -> "%s\\.%s".formatted(i.getSchema(), i.getTb()))
                .collect(Collectors.joining(","));
    }
}
