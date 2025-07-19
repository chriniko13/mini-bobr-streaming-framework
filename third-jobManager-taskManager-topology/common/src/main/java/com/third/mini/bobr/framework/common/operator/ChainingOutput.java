package com.third.mini.bobr.framework.common.operator;

import lombok.extern.slf4j.Slf4j;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Handles the output of one operator and forwards it to the next operator in the chain.
 * This class ensures thread-safe data transfer between operators.
 *
 * @param <T> The type of elements being passed between operators
 */
@Slf4j
public final class ChainingOutput<T, R> implements Operator.Output<T>, Serializable {


    private final Operator<T, R> nextOperator;
    private final Operator.Output<R> nextOutput;
    private final AtomicBoolean isRunning;
    private final Object checkpointLock;

    /**
     * Creates a new ChainingOutput that forwards elements to the next operator.
     *
     * @param nextOperator The next operator in the chain
     * @param nextOutput The output collector for the next operator
     * @param isRunning Flag indicating if the pipeline is still running
     * @param checkpointLock The lock used for checkpoint synchronization
     */
    public ChainingOutput(
            Operator<T, R> nextOperator,
            Operator.Output<R> nextOutput,
            AtomicBoolean isRunning,
            Object checkpointLock) {
        this.nextOperator = nextOperator;
        this.nextOutput = nextOutput;
        this.isRunning = isRunning;
        this.checkpointLock = checkpointLock;
    }

    @Override
    public void collect(T record) {
        if (!isRunning.get()) {
            return; // Early return if pipeline is shutting down
        }

        try {
            synchronized (checkpointLock) {
                if (isRunning.get()) {
                    // Process the record through the next operator
                    nextOperator.process(record, nextOutput);
                }
            }
        } catch (Exception e) {
            log.error("Error processing record in operator chain: {}", e.getMessage(), e);
            throw new RuntimeException("Error in operator chain", e);
        }
    }

    @Override
    public void close() {
        // Propagate close to the next operator if it's a SinkFunction
        if (nextOperator instanceof SinkFunction) {
            try {
                nextOperator.close();
            } catch (Exception e) {
                log.error("Error closing sink operator: {}", e.getMessage(), e);
            }
        }
    }
}
