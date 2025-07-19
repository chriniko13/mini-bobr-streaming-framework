package com.third.mini.bobr.framework.common.operator;

import java.io.Serializable;

/**
 * Base interface for all operators in the streaming framework.
 * 
 * @param <T> The type of input elements
 * @param <R> The type of output elements
 */
public interface Operator<T, R> extends Serializable {
    /**
     * Initializes the operator with the given context.
     * This is called once before any records are processed.
     * 
     * @throws Exception if an error occurs during initialization
     */
    default void open() throws Exception {}
    
    /**
     * Processes a single input record and produces output records.
     * 
     * @param value The input record to process
     * @param output The collector for output records
     * @throws Exception if an error occurs during processing
     */
    void process(T value, Output<R> output) throws Exception;
    
    /**
     * Cleans up any resources used by the operator.
     * This is called once after all records have been processed.
     * 
     * @throws Exception if an error occurs during cleanup
     */
    default void close() throws Exception {}
    
    /**
     * Interface for collecting output records.
     * 
     * @param <T> The type of elements being collected
     */
    interface Output<T> extends AutoCloseable {
        /**
         * Collects a record and forwards it to the next operator in the chain.
         * 
         * @param record The record to collect
         */
        void collect(T record);
        
        /**
         * Closes this output, indicating that no more records will be collected.
         * This allows for proper resource cleanup.
         */
        @Override
        default void close() {}
    }

}
