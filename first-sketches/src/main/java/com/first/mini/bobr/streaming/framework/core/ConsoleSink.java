package com.first.mini.bobr.streaming.framework.core;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class ConsoleSink<T> implements StreamSink<T> {
    @Override
    public void write(T data) {
        log.info("data >> {}", data);
    }
}
