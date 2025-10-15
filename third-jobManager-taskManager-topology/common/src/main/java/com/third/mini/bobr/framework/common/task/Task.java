package com.third.mini.bobr.framework.common.task;

import com.third.mini.bobr.framework.common.operator.Operator;
import com.third.mini.bobr.framework.common.serialization.OperatorSerializationUtils;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.SneakyThrows;

import java.io.Serializable;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Represents a task in the streaming framework that executes an operator.
 * A task is the unit of execution in the system.
 *
 * @param <T> The input type of the operator
 * @param <R> The output type of the operator
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public final class Task<T, R> implements Serializable {

    /** Maximum size of the output queue before applying backpressure */
    private static final int MAX_QUEUE_SIZE = 1000;

    /** Unique identifier for the task */
    private String taskId;

    /** ID of the job this task belongs to */
    private String jobId;

    /** ID of the operator this task executes */
    private String operatorId;

    /** Type of the task (SOURCE, PROCESS, SINK) */
    private TaskType type;

    /** Parallelism level for this task */
    @Builder.Default
    private int parallelism = 1;

    /** Name of the operator for display/logging purposes */
    private String operatorName;

    /** The operator instance (transient as it's not serialized) */
    private transient Operator<T, R> operator;

    /** Serialized form of the operator for network transfer */
    private byte[] serializedOperator;

    /** Output queue for this task's results */
    private final Queue<T> inputQueue = new ConcurrentLinkedQueue<>();

    /** Flag indicating if this task is still accepting new input */
    private final AtomicBoolean isActive = new AtomicBoolean(true);


    /**
     * Type of task based on the operator's role in the pipeline.
     */
    public enum TaskType {
        /** Source tasks generate data */
        SOURCE,

        /** Process tasks transform data */
        PROCESS,

        /** Sink tasks consume data */
        SINK
    }

    /**
     * Adds a record to the output queue if there's space
     * @param record The record to add
     * @return true if the record was added, false if the queue is full
     */
    public boolean offerInput(T record) {
        if (!isActive.get() || inputQueue.size() >= MAX_QUEUE_SIZE) {
            return false;
        }
        return inputQueue.offer(record);
    }

    /**
     * Retrieves and removes the next record from the output queue
     * @return The next record, or null if the queue is empty
     */
    public T pollInput() {
        return inputQueue.poll();
    }

    /**
     * Marks this task as inactive, preventing new records from being added
     */
    public void deactivate() {
        isActive.set(false);
    }

    /**
     * Checks if this task is still active
     * @return true if the task is active, false otherwise
     */
    public boolean isActive() {
        return isActive.get();
    }


    /**
     * Sets the operator and automatically serializes it for network transfer.
     */
    @SneakyThrows
    public void setOperator(Operator<T, R> operator) {
        this.operator = operator;
        if (operator != null) {
            this.serializedOperator = OperatorSerializationUtils.serializeOperator(operator);
        } else {
            this.serializedOperator = null;
        }
    }

    /**
     * Deserializes and returns the operator.
     */
    @SneakyThrows
    public Operator<T, R> getOperator() {
        if (operator == null && serializedOperator != null) {
            operator = OperatorSerializationUtils.deserializeOperator(serializedOperator);
        }
        return operator;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Task<?, ?> task = (Task<?, ?>) o;
        return Objects.equals(taskId, task.taskId) && 
               Objects.equals(jobId, task.jobId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(taskId, jobId);
    }
}
