package com.third.mini.bobr.framework.common.operator.sink;

import com.third.mini.bobr.framework.common.operator.SinkFunction;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * A sink function that collects elements into an in-memory list.
 */
public final class ListSinkFunction<T> implements SinkFunction<T> {


    private final List<T> resultList;
    
    public ListSinkFunction() {
        this.resultList = Collections.synchronizedList(new ArrayList<>());
    }
    
    @Override
    public void write(T value) {
        resultList.add(value);
    }
    
    /**
     * Returns an unmodifiable view of the collected results.
     */
    public List<T> getResults() {
        return Collections.unmodifiableList(resultList);
    }
    
    /**
     * Clears the collected results.
     */
    public void clear() {
        resultList.clear();
    }
}
