package com.mini.bobr.framework;

import com.mini.bobr.framework.model.Person;
import com.mini.bobr.framework.operator.*;
import com.third.mini.bobr.framework.common.operator.Operator;
import com.third.mini.bobr.framework.common.task.Task;
import com.third.mini.bobr.framework.common.task.Task.TaskType;
import com.third.mini.bobr.framework.common.dag.ExecutionGraph;
import com.third.mini.bobr.framework.taskmanager.TaskExecutor;
import com.third.mini.bobr.framework.taskmanager.TaskManager;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

@Slf4j
public class Main {
    public static void main(String[] args) throws Exception {
        log.info("Starting Person Data Processing Pipeline");

        // Create a simple in-memory TaskManager for demonstration
        TaskManager taskManager = new TaskManager("localhost",
                8080, 8081
        );
        
        // Create the execution graph
        String jobId = "person-data-pipeline";
        ExecutionGraph executionGraph = new ExecutionGraph(jobId);
        
        // Create operators
        Operator<Void, Person> source = new PersonSourceFunction();
        Operator<Person, Person> formatter = new PersonEmailFormatter();
        Operator<Person, Void> sink = new PersonLoggerSink();
        
        // Create tasks
        Task<Void, Person> sourceTask = Task.<Void, Person>builder()
                .taskId("source-1")
                .jobId(jobId)
                .operatorId("person-source")
                .type(TaskType.SOURCE)
                .operator(source)
                .build();
                
        Task<Person, Person> mapTask = Task.<Person, Person>builder()
                .taskId("map-1")
                .jobId(jobId)
                .operatorId("email-formatter")
                .type(TaskType.PROCESS)
                .operator(formatter)
                .build();
                
        Task<Person, Void> sinkTask = Task.<Person, Void>builder()
                .taskId("sink-1")
                .jobId(jobId)
                .operatorId("logger-sink")
                .type(TaskType.SINK)
                .operator(sink)
                .build();
        
        // Build the execution graph
        executionGraph.addOperator(sourceTask.getOperatorId(), source, sourceTask.getTaskId());
        executionGraph.addOperator(mapTask.getOperatorId(), formatter, mapTask.getTaskId());
        executionGraph.addOperator(sinkTask.getOperatorId(), sink, sinkTask.getTaskId());
        
        // Connect the operators
        executionGraph.connectOperators(sourceTask.getOperatorId(), mapTask.getOperatorId());
        executionGraph.connectOperators(mapTask.getOperatorId(), sinkTask.getOperatorId());
        
        // Submit tasks in reverse order (sink first, then map, then source)
        // This ensures all operators are registered before data starts flowing
        taskManager.submitTask(sinkTask);
        taskManager.submitTask(mapTask);
        taskManager.submitTask(sourceTask);
        
        // For demo purposes, let the pipeline run for a while
        log.info("Pipeline started. Running for 10 seconds...");
        Thread.sleep(10000);
        
        log.info("Shutting down pipeline...");
        // In a real application, we would properly shut down the task manager
        // taskManager.shutdown();
        
        log.info("Person Data Processing Pipeline completed");
    }
}