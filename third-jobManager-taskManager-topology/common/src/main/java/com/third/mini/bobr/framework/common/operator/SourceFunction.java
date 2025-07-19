package com.third.mini.bobr.framework.common.operator;

/**
 * Interface for source operators that generate data.
 * 
 * @param <T> The type of elements produced by this source
 */
public interface SourceFunction<T> extends Operator<Void, T> {
    /**
     * Runs the source function.
     * The source should invoke {@link SourceContext#collect} for emitting elements.
     * 
     * @param ctx The source context for emitting elements and accessing runtime information
     * @throws Exception if an error occurs during execution
     */
    void run(SourceContext<T> ctx) throws Exception;

    /**
     * Cancels the source function. This is called when the source should stop emitting records.
     * The implementation should be non-blocking as it may be called from a different thread.
     */
    void cancel();

    default void process(Void value, Output<T> output) throws Exception {
        throw new UnsupportedOperationException("Source functions should implement run() instead");
    }

    /**
     * Interface for collecting output records from a source and accessing runtime information.
     * 
     * @param <T> The type of elements being collected
     */
    interface SourceContext<T> extends Operator.Output<T> {
        /**
         * Gets the checkpoint lock object used to ensure thread safety during checkpointing.
         * All state modifications must be performed while holding this lock to ensure consistency.
         *
         * @return The checkpoint lock object (must not be null)
         */
        Object getCheckpointLock();
        
        /**
         * Emits one record from the source.
         * Must be called while holding the checkpoint lock.
         *
         * @param element The element to emit (must not be null)
         * @throws IllegalStateException if called without holding the checkpoint lock
         * @throws NullPointerException if the element is null
         */
        @Override
        void collect(T element);
        
        /**
         * Marks the source to be canceled. Source should finish emitting records as soon as possible.
         * This method is thread-safe and can be called from any thread.
         */
        void markAsCancelled();
        
        /**
         * Checks if the source has been canceled.
         * 
         * @return true if the source has been canceled, false otherwise
         */
        boolean isCancelled();
        
        /**
         * Closes this context, indicating that no more records will be collected.
         * This allows for proper resource cleanup.
         */
        @Override
        default void close() {}
    }
}
