package com.first.mini.bobr.streaming.framework.core;


import java.util.function.Function;

public class MapProcessor<T, R> implements StreamProcessor<T, R> {

    private final Function<T, R> function;

    public MapProcessor(Function<T, R> function) {
        this.function = function;
    }

    @Override
    public R process(T t) {
        return function.apply(t);
    }
}
