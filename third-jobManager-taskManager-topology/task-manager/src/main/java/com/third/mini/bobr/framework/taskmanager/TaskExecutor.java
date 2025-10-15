package com.third.mini.bobr.framework.taskmanager;

import com.third.mini.bobr.framework.common.dag.ExecutionGraph;
import com.third.mini.bobr.framework.common.dag.OperatorConnection;
import com.third.mini.bobr.framework.common.task.Task;
import com.third.mini.bobr.framework.common.operator.*;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

/**
 * Executes a single task in a pipeline of operators.
 * Handles the execution lifecycle and data flow between operators.
 *
 * @param <T> The input type of the task
 * @param <R> The output type of the task
 */
@Slf4j
public final class TaskExecutor<T, R> implements Runnable {

    private static final int POLL_TIMEOUT_MS = 100;

    private static final int MAX_RETRIES_ON_BACKPRESSURE = 3;
    private static final int BACKPRESSURE_RETRY_DELAY_MS = 50;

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

        if (Thread.currentThread().isInterrupted()) {
            log.info("Task {} interrupted", task.getTaskId());
            return;
        }

        executionThread = Thread.currentThread();
        log.info("Starting execution of task: {}", task.getTaskId());

        try {
            // Update status to RUNNING by communicating that to JobManager through TaskManager
            statusUpdater.updateStatus(TaskStatusUpdate.running(task.getTaskId(), task.getJobId()));

            // Get the operator
            final Operator<T, R> operator = task.getOperator();
            if (operator == null) {
                throw new IllegalStateException("No operator set for task: " + task.getTaskId());
            }

            try {
                // Initialize the operator
                operator.open();

                // Execute based on operator type
                if (operator instanceof SourceFunction) {
                    @SuppressWarnings("unchecked")
                    SourceFunction<R> castedOperator = (SourceFunction<R>) operator;
                    executeSource(castedOperator);

                } else if (operator instanceof SinkFunction) {
                    @SuppressWarnings("unchecked")
                    SinkFunction<T> castedOperator = (SinkFunction<T>) operator;
                    executeSink(castedOperator);

                } else {
                    executeOperator(operator);
                }

                // Update status to COMPLETED by communicating that to JobManager through TaskManager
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
        source.run(new SourceFunction.SourceContext<>() {
            private final Object checkpointLock = new Object(); // TODO this in the future should be used from checkpoint mechanism...

            @Override
            public Object getCheckpointLock() {
                return checkpointLock;
            }

            @Override
            public void collect(R element) {
                Objects.requireNonNull(element, "Element cannot be null");

                if (!isRunning.get()) {
                    log.warn("Task is not running - early skipping");
                    return;
                }

                // Get downstream tasks from the execution graph
                final List<Task<?, ?>> downstreamTasks = getDownstreamTasks();
                if (downstreamTasks.isEmpty()) {
                    log.warn("No downstream tasks found for source operator");
                    return;
                }

                // Forward the element to all downstream tasks
                for (final Task<?, ?> downstreamTask : downstreamTasks) {

                    boolean added = false;
                    int attempts = 0;

                    @SuppressWarnings("unchecked") final Task<R, ?> castedDownstreamTask = (Task<R, ?>) downstreamTask;

                    while (!added && attempts < MAX_RETRIES_ON_BACKPRESSURE && isRunning.get()) {

                        synchronized (checkpointLock) {
                            added = castedDownstreamTask.offerInput(element);
                        }

                        if (!added) {
                            attempts++;
                            try {
                                Thread.sleep(BACKPRESSURE_RETRY_DELAY_MS);
                            } catch (InterruptedException e) {
                                if (!Thread.currentThread().isInterrupted()) {
                                    Thread.currentThread().interrupt();
                                }
                            }
                        }
                    }

                    if (!added) {
                        log.warn("Failed to forward element to downstream task after {} attempts", MAX_RETRIES_ON_BACKPRESSURE);
                        // TODO act accordingly based on strategy...
                    }
                }

                log.trace("Source emitted: {}", element);
            }

            @Override
            public void markAsCancelled() {
                isRunning.set(false);
                task.deactivate();
                Thread execThread = executionThread;
                if (execThread != null) {
                    execThread.interrupt();
                }
            }

            @Override
            public boolean isCancelled() {
                return !isRunning.get();
            }

            @Override
            public void close() {
                // No-op
            }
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
        if (operator instanceof SinkFunction) {
            throw new IllegalStateException("executeOperator should not be called from a sink operator");
        }

        log.info("Executing operator for task: {}", task.getTaskId());
        final Object checkpointLock = new Object();

        // Create the output collector that will forward to the next operator
        final Operator.Output<R> output = createOutputCollector(checkpointLock);

        try {

            while (isRunning.get() && !Thread.currentThread().isInterrupted()) {
                T input = task.pollInput();
                if (input != null) {
                    operator.process(input, output);
                } else {
                    // No input available, wait a bit before polling again
                    try {
                        Thread.sleep(POLL_TIMEOUT_MS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        log.info("Operator execution interrupted");
                        break;
                    }
                }
            }

        } catch (Exception e) {
            log.error("Error in operator execution", e);
            throw e;

        } finally {
            // Close the output
            try {
                output.close();
            } catch (Exception e) {
                log.error("Error closing output", e);
            }

        }
    }

    private void executeSink(SinkFunction<T> sink) throws Exception {
        log.info("Executing sink for task: {}", task.getTaskId());

        try {

            while (isRunning.get() && !Thread.currentThread().isInterrupted()) {
                T input = task.pollInput();
                if (input != null) {
                    sink.write(input);
                    log.trace("Sink processed: {}", input);
                } else {
                    // No input available, wait a bit before polling again
                    try {
                        Thread.sleep(POLL_TIMEOUT_MS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        log.info("Sink execution interrupted");
                        break;
                    }
                }
            }
        } catch (Exception e) {
            log.error("Error in sink execution", e);
            throw e;
        }
    }

    /**
     * Creates an output collector that forwards records to downstream tasks.
     *
     * @param checkpointLock The checkpoint lock for synchronization
     * @return An output collector implementation
     */
    private Operator.Output<R> createOutputCollector(Object checkpointLock) {
        return new Operator.Output<R>() {
            @Override
            public void collect(R record) {
                Objects.requireNonNull(record, "Record cannot be null");

                if (!isRunning.get()) {
                    log.warn("Task is not running - skipping record collection");
                    return;
                }

                // Get downstream tasks
                final List<Task<?, ?>> downstreamTasks = getDownstreamTasks();
                if (downstreamTasks.isEmpty()) {
                    log.warn("No downstream tasks found for operator");
                    return;
                }

                // Forward the record to all downstream tasks
                for (final Task<?, ?> downstreamTask : downstreamTasks) {
                    boolean added = false;
                    int attempts = 0;

                    @SuppressWarnings("unchecked") final Task<R, ?> castedDownstreamTask = (Task<R, ?>) downstreamTask;

                    while (!added && attempts < MAX_RETRIES_ON_BACKPRESSURE && isRunning.get()) {
                        synchronized (checkpointLock) {
                            added = castedDownstreamTask.offerInput(record);
                        }

                        if (!added) {
                            attempts++;
                            try {
                                Thread.sleep(BACKPRESSURE_RETRY_DELAY_MS);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                log.warn("Interrupted while waiting for backpressure retry");
                                return;
                            }
                        }
                    }

                    if (!added) {
                        log.warn("Failed to forward record to downstream task after {} attempts", MAX_RETRIES_ON_BACKPRESSURE);
                        // TODO: Handle backpressure strategy (drop, buffer, etc.)
                    }
                }

                log.trace("Operator emitted: {}", record);
            }

            @Override
            public void close() {
                log.debug("Output collector closed for task: {}", task.getTaskId());
            }
        };
    }

    /**
     * Gets the list of upstream tasks that provide input to this task
     */
    private List<Task<?, ?>> getUpstreamTasks() {
        return executionGraph.getOperatorInputs(task.getOperatorId())
                .stream()
                .map(OperatorConnection::getSourceOperatorId)
                .map(executionGraph::getTaskForOperator)
                .filter(Optional::isPresent)
                .map(Optional::get)
                .collect(Collectors.toList());
    }

    /**
     * Gets the list of downstream tasks that consume this task's output
     */
    private List<Task<?, ?>> getDownstreamTasks() {
        return executionGraph.getOperatorOutputs(task.getOperatorId())
                .stream()
                .map(OperatorConnection::getTargetOperatorId)
                .map(executionGraph::getTaskForOperator)
                .filter(Optional::isPresent)
                .map(Optional::get)
                .collect(Collectors.toList());
    }

    public void cancel() {
        // Atomically set the running flag to false if it was true
        if (isRunning.compareAndSet(true, false)) {
            // Mark task as inactive
            task.deactivate();

            // Interrupt the execution thread if it exists
            Thread execThread = this.executionThread;
            if (execThread != null) {
                execThread.interrupt();
            }

            log.info("Task {} cancelled", task.getTaskId());
        }
    }

    public boolean isRunning() {
        return isRunning.get();
    }
}
