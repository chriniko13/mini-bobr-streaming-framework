package com.third.mini.bobr.framework.common.operator.source;

import com.third.mini.bobr.framework.common.operator.SourceFunction;

import java.util.Iterator;
import java.util.List;
import java.util.Objects;

/**
 * A source function that reads elements from an in-memory list in a thread-safe manner.
 * This implementation ensures that:
 * 1. Element emission is protected by the checkpoint lock
 * 2. Cancellation is thread-safe
 * 3. No elements are emitted after cancellation
 *
 * @param <T> The type of elements produced by this source
 */
public final class ListSourceFunction<T> implements SourceFunction<T> {
    private final List<T> elements;
    private transient volatile boolean isRunning = true;

    /**
     * Creates a new ListSourceFunction that will emit the elements from the given list.
     * The list is not copied, so it should not be modified after being passed to this constructor.
     *
     * @param elements The list of elements to emit
     * @throws NullPointerException if elements is null
     */
    public ListSourceFunction(List<T> elements) {
        this.elements = Objects.requireNonNull(elements, "Elements list cannot be null");
    }

    @Override
    public void run(SourceContext<T> ctx) throws Exception {
        final Iterator<T> iterator = elements.iterator();
        final Object checkpointLock = ctx.getCheckpointLock();

        while (isRunning && iterator.hasNext()) {
            final T nextElement;
            
            // Get the next element outside the lock to minimize lock hold time
            synchronized (checkpointLock) {
                if (!isRunning) {
                    // Check again in case we were cancelled while waiting for the lock
                    break;
                }
                nextElement = iterator.next();
            }
            
            // Emit the element while holding the checkpoint lock
            // This ensures that checkpoints are consistent with the emitted elements
            synchronized (checkpointLock) {
                if (isRunning) {
                    ctx.collect(nextElement);
                }
            }
            
            // Small delay to prevent tight loops in testing
            Thread.sleep(10);
        }
    }

    @Override
    public void cancel() {
        // Volatile write ensures visibility to other threads
        isRunning = false;
    }

    @Override
    public void process(Void value, Output<T> output) throws Exception {
        // This method should never be called for source functions
        throw new UnsupportedOperationException("Source functions should implement run() instead");
    }
}
