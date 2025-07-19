package com.second.mini.bobr.streaming.framework.core.window;

import java.util.*;
import java.util.function.Consumer;

public class CountWindow<T> implements Window<T> {

    private final int maxSize;
    private final List<T> items;
    private final List<List<T>> splittedByCount;

    public CountWindow(int maxSize) {
        this.maxSize = maxSize;
        this.items = new LinkedList<>();
        this.splittedByCount = new LinkedList<>();
    }

    @Override
    public void add(T item) {
        items.add(item);
        if (isFull()) {

            int remaining = maxSize;
            List<T> temp = new ArrayList<>(maxSize);

            Iterator<T> iterator = items.iterator();

            while (iterator.hasNext() && remaining > 0) {
                T t = iterator.next();
                temp.add(t);
                iterator.remove();
                remaining--;
            }

            splittedByCount.add(temp);

        }
    }

    @Override
    public void trigger(Consumer<Collection<T>> outputHandler) {
        if (!splittedByCount.isEmpty()) {

            Iterator<List<T>> iterator = splittedByCount.iterator();
            while (iterator.hasNext()) {
                List<T> splitted = iterator.next();
                outputHandler.accept(splitted);
                iterator.remove();
            }

        }
    }

    @Override
    public boolean isFull() {
        return items.size() >= maxSize;
    }

    @Override
    public void clear() {
        items.clear();
    }
}
