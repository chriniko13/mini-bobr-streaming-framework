package com.third.mini.bobr.framework.taskmanager;

import com.third.mini.bobr.framework.common.dag.ExecutionGraph;
import com.third.mini.bobr.framework.common.network.NetworkUtils;
import com.third.mini.bobr.framework.common.task.Task;
import com.third.mini.bobr.framework.common.task.TaskManagerRegistration;
import com.third.mini.bobr.framework.common.task.TaskStatus;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Slf4j
public final class TaskManager implements TaskStatusUpdater {

    private final String taskManagerId;

    private final String jobManagerHost;
    private final int jobManagerPort;

    private final int localPort;

    private final ExecutorService taskExecutorService;
    private final Map<String, TaskExecutor<?, ?>> runningExecutors = new ConcurrentHashMap<>();

    private final Map<String, ExecutionGraph> executionGraphByJobsIds;

    public TaskManager(String jobManagerHost, int jobManagerPort, int localPort) {
        this.taskManagerId = "tm-" + UUID.randomUUID().toString().substring(0, 8);
        this.jobManagerHost = jobManagerHost;
        this.jobManagerPort = jobManagerPort;
        this.localPort = localPort;
        this.taskExecutorService = Executors.newCachedThreadPool();

        this.executionGraphByJobsIds = new ConcurrentHashMap<>();
    }

    public void start() throws InterruptedException, TaskManagerRegistrationToJobManagerFailureException {
        log.info("Starting TaskManager {} on port {}", taskManagerId, localPort);

        // Register with JobManager
        registerWithJobManager();

        // Start server to receive tasks
        NetworkUtils.startServer(localPort, new TaskManagerHandler());
        log.info("TaskManager started successfully");
    }

    private void registerWithJobManager() throws TaskManagerRegistrationToJobManagerFailureException {

        final TaskManagerRegistration registration = new TaskManagerRegistration(
                        taskManagerId,
                        "localhost:" + localPort
                );

        try {
            ChannelFuture future = NetworkUtils.connectToServer(
                    jobManagerHost, jobManagerPort, new ChannelInboundHandlerAdapter() {
                        @Override
                        public void channelActive(ChannelHandlerContext ctx) {
                            ctx.writeAndFlush(registration);
                            ctx.close();
                        }
                    });

            future.sync();
        } catch (InterruptedException e) {
            String errorMessage = "Failed to register with JobManager, error: " + e.getMessage();
            log.error(errorMessage, e);
            throw new TaskManagerRegistrationToJobManagerFailureException(errorMessage, e);
        }
    }


    @ChannelHandler.Sharable
    private final class TaskManagerHandler extends ChannelInboundHandlerAdapter {
        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            if (msg instanceof Task) {
                submitTask((Task<?, ?>) msg);
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            log.error("Error in TaskManager handler", cause);
            ctx.close();
        }
    }

    /**
     * Submits a task for execution and adds its operator to the execution graph.
     * 
     * @param task The task to submit
     */
    public void submitTask(Task<?, ?> task) {
        log.info("Submitting task: {} of type {} with operator ID: {}", 
            task.getTaskId(), task.getType(), task.getOperatorId());

        String jobId = task.getJobId();
        ExecutionGraph executionGraph = executionGraphByJobsIds.computeIfAbsent(jobId, key -> new ExecutionGraph(jobId));

        // Add the operator to the execution graph
        executionGraph.addOperator(task.getOperatorId(), task.getOperator(),
                task.getTaskId(), task
        );

        
        // Create and start task executor with the execution graph
        TaskExecutor<?, ?> executor = new TaskExecutor<>(task, this, executionGraph);
        runningExecutors.put(task.getTaskId(), executor);
        
        // Submit for execution
        taskExecutorService.submit(executor);
        
        log.info("Task {} submitted and started", task.getTaskId());
    }

    /**
     * Establishes connections between operators in the execution graph for a given job.
     * This must be called after all tasks for the job have been submitted.
     * 
     * @param jobId The job ID
     * @param fromOperatorId The source operator ID
     * @param toOperatorId The target operator ID
     */
    public void connectOperators(String jobId, String fromOperatorId, String toOperatorId) {
        ExecutionGraph executionGraph = executionGraphByJobsIds.get(jobId);
        if (executionGraph == null) {
            throw new IllegalStateException("No execution graph found for job: " + jobId);
        }
        
        executionGraph.connectOperators(fromOperatorId, toOperatorId);
        log.info("Connected operators: {} -> {} in job {}", fromOperatorId, toOperatorId, jobId);
    }

    @Override
    public void updateStatus(TaskStatusUpdate statusUpdate) {
        try {
            final TaskStatus taskStatus = getTaskStatus(statusUpdate);

            log.debug("Sending task status update: {}", taskStatus);
            
            final ChannelFuture future = NetworkUtils.connectToServer(
                    jobManagerHost, jobManagerPort, new ChannelInboundHandlerAdapter() {
                        @Override
                        public void channelActive(ChannelHandlerContext ctx) {
                            ctx.writeAndFlush(taskStatus);
                            ctx.close();
                        }
                    });
            
            future.sync();
            
            // Clean up if this was a final state
            if (statusUpdate.isFinalState()) {
                TaskExecutor<?, ?> taskExecutor = runningExecutors.remove(statusUpdate.getTaskId());
                assert taskExecutor != null; // by design

                if (taskExecutor.isRunning()) {
                    taskExecutor.cancel();
                }
            }
            
        } catch (Exception e) {
            String errorMsg = "Failed to send task status update: " + e.getMessage();
            log.error(errorMsg, e);
            // In a production system, we'd want to retry failed status updates
        }
    }

    private TaskStatus getTaskStatus(TaskStatusUpdate statusUpdate) {

        // Map our internal status to the common TaskStatus
        final TaskStatus.Status status = switch (statusUpdate.getStatus()) {
            case RUNNING -> TaskStatus.Status.RUNNING;
            //
            case COMPLETED -> TaskStatus.Status.COMPLETED;
            //
            case FAILED -> TaskStatus.Status.FAILED;
            case CANCELED -> TaskStatus.Status.FAILED; // Map canceled to failed for now
        };


        return new TaskStatus(
                statusUpdate.getTaskId(),
                statusUpdate.getJobId(),
                null, // Type is not used in the current implementation
                status,
                taskManagerId,
                statusUpdate.getErrorMessage()
        );
    }

}
