package com.first.mini.bobr.streaming.framework.core;

public interface StreamProcessor<T, R> {
    R process(T t);
}
