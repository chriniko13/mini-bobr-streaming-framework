package com.mini.bobr.framework;

import com.mini.bobr.framework.model.Person;
import com.mini.bobr.framework.operator.*;
import com.third.mini.bobr.framework.common.job.Job;
import com.third.mini.bobr.framework.common.operator.Operator;
import com.third.mini.bobr.framework.common.task.Task;
import com.third.mini.bobr.framework.common.task.Task.TaskType;
import com.third.mini.bobr.framework.common.dag.ExecutionGraph;
import com.third.mini.bobr.framework.jobmanager.JobManager;
import com.third.mini.bobr.framework.taskmanager.TaskManager;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@Slf4j
public class Main {
    private static final int JOB_MANAGER_PORT = 8080;
    private static final int TASK_MANAGER_PORT = 8081;
    private static final String HOST = "localhost";
    private static final String JOB_ID = "person-data-pipeline";

    public static void main(String[] args) throws Exception {
        log.info("Starting Streaming Framework Showcase");

        // Start JobManager in a separate thread
        final JobManager jobManager = new JobManager(JOB_MANAGER_PORT);
        final CountDownLatch jobManagerStarted = new CountDownLatch(1);
        new Thread(() -> {
            try {
                jobManager.start();
                jobManagerStarted.countDown();
            } catch (InterruptedException e) {
                log.error("JobManager was interrupted", e);
                Thread.currentThread().interrupt();
            }
        }, "job-manager").start();


        jobManagerStarted.await();

        // Start TaskManager
        TaskManager taskManager = new TaskManager(HOST, JOB_MANAGER_PORT, TASK_MANAGER_PORT);
        taskManager.start();

        // Give some time for components to start
        Thread.sleep(1000);

        // TODO executionGraph and tasks should be created in the JobManager through user input from API
        // TODO meaning that we provide API constructs, so that user can create the logical topology
        // TODO and then from submission of the job, the JobManager will create the execution graph which will
        // TODO pass to TaskManager.

        // Create the execution graph
        ExecutionGraph executionGraph = new ExecutionGraph(JOB_ID);
        
        // Create operators
        Operator<Void, Person> source = new PersonSourceFunction();
        Operator<Person, Person> formatter = new PersonEmailFormatter();
        Operator<Person, Void> sink = new PersonLoggerSink();
        
        // Create tasks
        Task<Void, Person> sourceTask = Task.<Void, Person>builder()
                .taskId("source-1")
                .jobId(JOB_ID)
                .operatorId("person-source")
                .type(TaskType.SOURCE)
                .operator(source)
                .build();
                
        Task<Person, Person> mapTask = Task.<Person, Person>builder()
                .taskId("map-1")
                .jobId(JOB_ID)
                .operatorId("email-formatter")
                .type(TaskType.PROCESS)
                .operator(formatter)
                .build();
                
        Task<Person, Void> sinkTask = Task.<Person, Void>builder()
                .taskId("sink-1")
                .jobId(JOB_ID)
                .operatorId("logger-sink")
                .type(TaskType.SINK)
                .operator(sink)
                .build();
        
        // Build the execution graph
        executionGraph.addOperator(sourceTask.getOperatorId(), source,
                sourceTask.getTaskId(), sourceTask
        );
        executionGraph.addOperator(mapTask.getOperatorId(), formatter,
                mapTask.getTaskId(), mapTask
        );
        executionGraph.addOperator(sinkTask.getOperatorId(), sink,
                sinkTask.getTaskId(), sinkTask
        );
        
        // Submit tasks in reverse order (sink first, then map, then source)
        // This ensures all operators are registered before data starts flowing
        taskManager.submitTask(sinkTask);
        taskManager.submitTask(mapTask);
        taskManager.submitTask(sourceTask);

        // Establish connections between operators in the TaskManager's ExecutionGraph
        taskManager.connectOperators(JOB_ID, sourceTask.getOperatorId(), mapTask.getOperatorId());
        taskManager.connectOperators(JOB_ID, mapTask.getOperatorId(), sinkTask.getOperatorId());

        // Create and submit the job (for future use when JobManager API is complete)
        Job job = new Job();
        job.setJobId(JOB_ID);
        job.setTasks(List.of(sourceTask, mapTask, sinkTask));
        
        log.info("Job created: {}", JOB_ID);
        // Note: JobManager.submitJob() and Job.setExecutionGraph() are not yet implemented

        // For demo purposes, let the pipeline run for a while
        log.info("Pipeline started. Running for 30 seconds...");
        Thread.sleep(30_000);
        
        log.info("Shutting down...");
        System.exit(0);
    }
}