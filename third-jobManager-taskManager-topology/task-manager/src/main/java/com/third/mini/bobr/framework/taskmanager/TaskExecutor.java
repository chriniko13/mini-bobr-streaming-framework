package com.third.mini.bobr.framework.taskmanager;

import com.third.mini.bobr.framework.common.dag.ExecutionGraph;
import com.third.mini.bobr.framework.common.task.Task;
import com.third.mini.bobr.framework.common.operator.*;
import lombok.extern.slf4j.Slf4j;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Executes a single task in a pipeline of operators.
 * Handles the execution lifecycle and data flow between operators.
 *
 * @param <T> The input type of the task
 * @param <R> The output type of the task
 */
@Slf4j
public final class TaskExecutor<T, R> implements Runnable {

    private final Task<T, R> task; // the task to be executed from this taskExecutor == one thread inside the JVM process

    private final TaskStatusUpdater statusUpdater;
    private final ExecutionGraph executionGraph;

    private final AtomicBoolean isRunning = new AtomicBoolean(false);

    private Thread executionThread;

    public TaskExecutor(Task<T, R> task, TaskStatusUpdater statusUpdater, ExecutionGraph executionGraph) {
        this.task = task;
        this.statusUpdater = statusUpdater;
        this.executionGraph = executionGraph;
    }

    @Override
    public void run() {
        if (!isRunning.compareAndSet(false, true)) {
            log.warn("Task {} is already running", task.getTaskId());
            return;
        }

        executionThread = Thread.currentThread();
        log.info("Starting execution of task: {}", task.getTaskId());

        try {
            // Update status to RUNNING
            statusUpdater.updateStatus(TaskStatusUpdate.running(task.getTaskId(), task.getJobId()));

            // Get the operator
            Operator<T, R> operator = task.getOperator();
            if (operator == null) {
                throw new IllegalStateException("No operator set for task: " + task.getTaskId());
            }

            // Initialize the operator
            operator.open();

            try {
                // Execute based on operator type
                if (operator instanceof SourceFunction) {
                    @SuppressWarnings("unchecked")
                    SourceFunction<R> castedOperator = (SourceFunction<R>) operator;
                    executeSource(castedOperator);
                } else {
                    executeOperator(operator);
                }

                // Update status to COMPLETED
                statusUpdater.updateStatus(TaskStatusUpdate.completed(task.getTaskId(), task.getJobId()));
                log.info("Task {} completed successfully", task.getTaskId());

            } finally {
                // Ensure operator is always closed
                try {
                    operator.close();
                } catch (Exception e) {
                    log.error("Error closing operator", e);
                }
            }

        } catch (Exception e) {
            log.error("Error executing task: {}", task.getTaskId(), e);
            statusUpdater.updateStatus(
                    TaskStatusUpdate.failed(task.getTaskId(), task.getJobId(), e.getMessage())
            );
        } finally {
            isRunning.set(false);
        }
    }

    private void executeSource(SourceFunction<R> source) throws Exception {
        // Create a lock object that will be used for checkpoint synchronization
        // TODO in the future this checkpointLock should be shared from the checkpointing mechanism
        final Object checkpointLock = new Object();

        // Create the output collector for the source
        Operator.Output<R> sourceOutput = createOutputCollector(checkpointLock);

        // For sources, we don't have input, we just run the source function
        source.run(new SourceFunction.SourceContext<>() {
            // The checkpoint lock object used for synchronizing with checkpoints
            private final Object lock = checkpointLock;

            @Override
            public Object getCheckpointLock() {
                return lock;
            }

            @Override
            public void collect(R element) {
                Objects.requireNonNull(element, "Element cannot be null");

                // Forward the element to the next operator while holding the checkpoint lock
                synchronized (lock) {
                    if (isRunning.get()) {
                        log.trace("Source emitting: {}", element);
                        sourceOutput.collect(element);
                    }
                }
            }

            @Override
            public void markAsCancelled() {
                // This can be called from any thread, so we need to synchronize
                synchronized (checkpointLock) {
                    isRunning.set(false);
                    Thread execThread = executionThread;
                    if (execThread != null) {
                        execThread.interrupt();
                    }
                }
            }

            @Override
            public boolean isCancelled() {
                return !isRunning.get();
            }

            @Override
            public void close() {
                try {
                    sourceOutput.close();
                } catch (Exception e) {
                    log.error("Error closing source output", e);
                }
            }
        });
    }

    /**
     * Creates an output collector that forwards elements to the next operator in the chain.
     * If this is the last operator in the chain, it will simply log the output.
     *
     * @param checkpointLock The lock to use for synchronization
     * @return An output collector for the current operator
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private Operator.Output<R> createOutputCollector(Object checkpointLock) {
        // Get the current operator ID from the task
        final String operatorId = executionGraph.getOperatorIdForTask(task.getTaskId())
                .orElseThrow(() -> new IllegalStateException("No operator found for task: " + task.getTaskId()));

        // Find the next operator in the execution graph
        return executionGraph.getNextOperator(operatorId)
                .map(nextEntry -> {
                    String nextOperatorId = nextEntry.getKey();
                    Operator nextOp = nextEntry.getValue();

                    log.debug("Creating chaining output from {} to {}",
                            operatorId, nextOperatorId);

                    // Create a chaining output that forwards to the next operator
                    final Operator.Output<Object> nextOutput = createNextOutput(checkpointLock, nextOperatorId);

                    return (Operator.Output<R>) new ChainingOutput(
                            nextOp,
                            nextOutput,
                            isRunning,
                            checkpointLock
                    );
                })
                .orElseGet(() -> {
                    // No next operator, just log the output
                    log.debug("No next operator for {}, using logging output", operatorId);
                    return record -> {
                        if (isRunning.get()) {
                            log.trace("Final output: {}", record);
                        }
                    };
                });
    }

    /**
     * Creates an output collector for the next operator in the chain.
     * This allows for multi-stage chaining of operators.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private <N> Operator.Output<N> createNextOutput(Object checkpointLock, String nextOperatorId) {
        return executionGraph.getNextOperator(nextOperatorId)
                .map(nextEntry -> {
                    String nextOpId = nextEntry.getKey();
                    Operator nextOp = nextEntry.getValue();

                    log.debug("Creating next chaining output from {} to {}",
                            nextOperatorId, nextOpId);

                    return (Operator.Output<N>) new ChainingOutput(
                            nextOp,
                            createNextOutput(checkpointLock, nextOpId),
                            isRunning,
                            checkpointLock
                    );
                })
                .orElseGet(() -> {
                    // No more operators in the chain, just log the output
                    log.debug("No next operator for {}, using final logging output", nextOperatorId);
                    return record -> {
                        if (isRunning.get()) {
                            log.trace("Final output in chain: {}", record);
                        }
                    };
                });
    }

    /**
     * Executes a non-source operator by processing input records.
     *
     * @param operator The operator to execute
     * @throws Exception if an error occurs during execution
     */
    private void executeOperator(Operator<T, R> operator) throws Exception {
        if (operator instanceof SourceFunction) {
            throw new IllegalStateException("executeOperator should not be called from a source operator");
        }

        log.info("Executing operator for task: {}", task.getTaskId());

        // Create a checkpoint lock for this operator
        // TODO in the future this checkpointLock should be shared from the checkpointing mechanism
        final Object checkpointLock = new Object();

        // Create the output collector that will forward to the next operator
        final Operator.Output<R> output = createOutputCollector(checkpointLock);

        try {
            // Open the operator
            operator.open();


            // In a real implementation, we would have a proper input stream
            // For now, we'll just log that we would process input
            log.debug("Would process input records for operator: {}",
                    operator.getClass().getSimpleName());

            // TODO we miss the previous value.... ==> we need to provide previous value
            operator.process(null, output);

        } catch (Exception e) {
            log.error("Error in operator execution", e);
            throw e;
        } finally {
            // Ensure the operator is properly closed
            try {
                operator.close();
            } catch (Exception e) {
                log.error("Error closing operator", e);
            }

            // Close the output
            try {
                output.close();
            } catch (Exception e) {
                log.error("Error closing output", e);
            }
        }
    }

    /**
     * Cancels the task execution. This method is thread-safe and can be called from any thread.
     * It will:
     * 1. Set the running flag to false
     * 2. Interrupt the execution thread if it's running
     * 3. Ensure all resources are properly released
     */
    public void cancel() {
        // Atomically set the running flag to false if it was true
        if (isRunning.compareAndSet(true, false)) {
            // Interrupt the execution thread if it exists
            Thread execThread = this.executionThread;
            if (execThread != null) {
                execThread.interrupt();
            }
        }
    }

    public boolean isRunning() {
        return isRunning.get();
    }

    /**
     * Interface for updating task status.
     */
    public interface TaskStatusUpdater {
        void updateStatus(TaskStatusUpdate statusUpdate);
    }
}
