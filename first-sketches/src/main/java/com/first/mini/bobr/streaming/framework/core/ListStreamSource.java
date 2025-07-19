package com.first.mini.bobr.streaming.framework.core;


import java.util.Iterator;
import java.util.List;

public class ListStreamSource<T> implements StreamSource<T> {
    private final List<T> data;

    public ListStreamSource(List<T> data) {
        this.data = data;
    }

    @Override
    public Iterator<T> getStream() {
        return data.iterator();
    }
}
