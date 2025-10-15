package com.third.mini.bobr.framework.jobmanager;

import com.third.mini.bobr.framework.common.job.Job;
import com.third.mini.bobr.framework.common.network.NetworkUtils;
import com.third.mini.bobr.framework.common.task.Task;
import com.third.mini.bobr.framework.common.task.TaskManagerRegistration;
import com.third.mini.bobr.framework.common.task.TaskStatus;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import lombok.extern.slf4j.Slf4j;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
public final class JobManager {

    private final int port;

    private final Map<String, Job> jobsByJobId = new ConcurrentHashMap<>();

    private final Map<String, List<TaskStatus>> taskStatusesByJobId = new ConcurrentHashMap<>();

    private final Map<String, String> taskManagersAddressesByIds = new ConcurrentHashMap<>(); // taskManagerId -> address

    public JobManager(int port) {
        this.port = port;
    }

    public void start() throws InterruptedException {
        log.info("Starting JobManager on port {}", port);
        NetworkUtils.startServer(port, new JobManagerHandler());
        log.info("JobManager started successfully");
    }

    @ChannelHandler.Sharable
    private final class JobManagerHandler extends ChannelInboundHandlerAdapter {
        @Override
        public void channelRead(final ChannelHandlerContext ctx, final Object msg) {
            if (msg instanceof Job job) {
                handleJobSubmission(job, ctx);

            } else if (msg instanceof TaskStatus) {
                handleTaskStatusUpdate((TaskStatus) msg);

            } else if (msg instanceof TaskManagerRegistration taskManagerRegistration) {
                handleTaskManagerRegistration(taskManagerRegistration, ctx);
            }
        }

        @Override
        public void exceptionCaught(final ChannelHandlerContext ctx, final Throwable cause) {
            log.error("Error in JobManager handler, error: {}", cause.getMessage(), cause);
            ctx.close();
        }
    }

    private void handleJobSubmission(final Job job, final ChannelHandlerContext ctx) {
        log.info("Received new job: {}", job.getJobId());
        jobsByJobId.put(job.getJobId(), job);

        // Initialize task statuses
        final List<TaskStatus> statuses = new ArrayList<>();

        for (final Task<?, ?> task : job.getTasks()) {
            statuses.add(new TaskStatus(
                    task.getTaskId(),
                    job.getJobId(),
                    task.getType(),
                    TaskStatus.Status.PENDING,
                    null,
                    null
            ));
        }
        taskStatusesByJobId.put(job.getJobId(), statuses);

        // Schedule tasks for execution from task manager(s)
        scheduleTasks(job);
    }

    private void scheduleTasks(final Job job) {
        if (taskManagersAddressesByIds.isEmpty()) {
            log.warn("No TaskManagers available to schedule tasks");
            return;
        }


        final List<String> taskManagerIds = new ArrayList<>(taskManagersAddressesByIds.keySet());
        int currentTaskManager = 0;

        for (final Task<?, ?> task : job.getTasks()) {
            // ROUND ROBIN FASHION
            final String taskManagerIdToAssign = taskManagerIds.get(
                    currentTaskManager++ % taskManagerIds.size()
            );

            assignTaskToManager(task, taskManagerIdToAssign);
        }
    }

    private void assignTaskToManager(final Task task, final String taskManagerIdToAssign) {

        final String tmAddress = taskManagersAddressesByIds.get(taskManagerIdToAssign);

        // In a real implementation, we'd send the task to the TaskManager
        log.info("Assigning task {} to TaskManager {}", task.getTaskId(), taskManagerIdToAssign);
        // TODO add call to TM and assign

        // Update task status
        updateTaskStatus(
                task.getTaskId(), task.getJobId(),
                TaskStatus.Status.RUNNING, taskManagerIdToAssign
        );
    }

    private void handleTaskStatusUpdate(final TaskStatus status) {
        log.info("Task {} status update: {}", status.getTaskId(), status.getStatus());
        updateTaskStatus(
                status.getTaskId(), status.getJobId(),
                status.getStatus(), status.getWorkerId()
        );
    }

    private void updateTaskStatus(final String taskId, final String jobId,
                                  final TaskStatus.Status status, final String workerId) {

        final List<TaskStatus> statuses = taskStatusesByJobId.get(jobId);
        if (statuses == null) {
            return;
        }

        statuses.stream()
                .filter(rec -> Objects.equals(rec.getTaskId(), taskId))
                .forEach(rec -> {
                    log.info("Will update taskStatus of jobId: {} and taskId: {} with status: {} to workerId: {}",
                            jobId, rec.getTaskId(), status, workerId
                    );

                    rec.setStatus(status);
                    rec.setWorkerId(workerId);
                });
    }

    private void handleTaskManagerRegistration(final TaskManagerRegistration reg,
                                               final ChannelHandlerContext ctx) {

        log.info("Registered TaskManager: {} at {}", reg.getTaskManagerId(), reg.getAddress());
        taskManagersAddressesByIds.put(reg.getTaskManagerId(), reg.getAddress());
    }

}