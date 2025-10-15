package com.third.mini.bobr.framework.common.operator;

import java.util.Objects;

/**
 * Interface for sink operators that consume data.
 * 
 * @param <T> The type of elements consumed by this sink
 */
public interface SinkFunction<T> extends Operator<T, Void> {
    /**
     * Writes the given value to the sink.
     * 
     * @param value The value to write (must not be null)
     * @throws Exception if an error occurs while writing the value
     */
    void write(T value) throws Exception;
    
    @Override
    default void process(T value, Output<Void> output) throws Exception {
        Objects.requireNonNull(value, "Value cannot be null");

        write(value);
    }
    
    @Override
    default void close() throws Exception {
        // Default implementation does nothing
    }
}
