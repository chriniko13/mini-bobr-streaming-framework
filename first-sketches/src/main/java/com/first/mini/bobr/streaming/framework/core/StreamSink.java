package com.first.mini.bobr.streaming.framework.core;

public interface StreamSink<T> {

    void write(T data);
}
