package com.dsp.extractor.canal;

import com.alibaba.otter.canal.common.AbstractCanalLifeCycle;
import com.alibaba.otter.canal.common.alarm.CanalAlarmHandler;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class CanalExceptionHandler extends AbstractCanalLifeCycle implements CanalAlarmHandler {

    public CanalExceptionHandler() {
    }

    public void sendAlarm(String destination, String msg) {
        log.error("Canal exception: {}", msg);
    }
}
