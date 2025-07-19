package com.second.mini.bobr.streaming.framework.core.window;

import java.util.Collection;
import java.util.function.Consumer;

public interface Window<T> {
    void add(T item);

    void trigger(Consumer<Collection<T>> outputHandler);

    boolean isFull();

    void clear();
}