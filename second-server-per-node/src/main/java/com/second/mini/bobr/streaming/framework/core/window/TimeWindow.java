package com.second.mini.bobr.streaming.framework.core.window;

import lombok.extern.slf4j.Slf4j;

import java.util.*;
import java.util.function.Consumer;

@Slf4j
public class TimeWindow<T> implements Window<T> {

    private final int windowPeriodInMs;
    private final List<T> items; // Note: the items we maintain 'inside' the provided: windowPeriodInMs
    private final Timer timer;

    public TimeWindow(int windowPeriodInMs) {
        this.windowPeriodInMs = windowPeriodInMs;
        this.items = new LinkedList<>();
        this.timer = new Timer();

        this.timer.schedule(new TimerTask() {

            @Override
            public void run() {
                // Note: clear items if window period passed.
                log.info("TimeWindow triggered with items: {}", items);
                clear();
            }
        }, windowPeriodInMs, windowPeriodInMs);
    }

    @Override
    public void add(T item) {
        items.add(item);
    }

    @Override
    public void trigger(Consumer<Collection<T>> outputHandler) {
        if (!items.isEmpty()) {
            outputHandler.accept(new ArrayList<>(items));  // Pass a copy of the items
        }
    }

    @Override
    public boolean isFull() {
        return false; // Time-based windows do not have a size limit
    }

    @Override
    public void clear() {
        items.clear();
    }
}
