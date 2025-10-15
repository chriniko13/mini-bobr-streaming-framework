package com.third.mini.bobr.framework.taskmanager;

import com.third.mini.bobr.framework.common.dag.ExecutionGraph;
import com.third.mini.bobr.framework.common.operator.MapFunction;
import com.third.mini.bobr.framework.common.operator.SourceFunction;
import com.third.mini.bobr.framework.common.operator.source.ListSourceFunction;
import com.third.mini.bobr.framework.common.task.Task;
import lombok.*;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;

import static org.assertj.core.api.AssertionsForInterfaceTypes.assertThat;

class TaskExecutorTest {

    @Test
    void sourceTask_worksOk() {

        // given
        Task<Void, SampleMessage> task = new Task<>("taskId", "jobId", "operatorId",
                Task.TaskType.SOURCE, 1, "operatorName", null, null);

        SourceFunction<SampleMessage> sourceFunction = new ListSourceFunction<>(
                List.of(new SampleMessage("messageId", "message"),
                        new SampleMessage("messageId2", "message2"),
                        new SampleMessage("messageId3", "message3")
                )
        );

        task.setOperator(sourceFunction);

        ExecutionGraph executionGraph = new ExecutionGraph("jobId");
        executionGraph.addOperator("operatorId", sourceFunction, "taskId", task);


        ConcurrentLinkedQueue<TaskStatusUpdate> taskStatusUpdates = new ConcurrentLinkedQueue<>();
        TaskStatusUpdater taskStatusUpdater = new TaskStatusUpdater() {

            @Override
            public void updateStatus(TaskStatusUpdate statusUpdate) {
                taskStatusUpdates.add(statusUpdate);
            }
        };

        TaskExecutor<Void, SampleMessage> underTest = new TaskExecutor<>(
                task, taskStatusUpdater, executionGraph
        );


        // when
        Thread taskExecutorThread = new Thread(() -> {
            underTest.run();
        });
        taskExecutorThread.start();


        // then
        Awaitility.await()
                .pollDelay(4, java.util.concurrent.TimeUnit.SECONDS)
                .pollInterval(Duration.ofSeconds(2))
                .atMost(16, java.util.concurrent.TimeUnit.SECONDS)
                .untilAsserted(() -> {


                    assertThat(taskStatusUpdates).hasSize(2);

                    TaskStatusUpdate taskStatusUpdate = taskStatusUpdates.poll();
                    assertThat(taskStatusUpdate.getStatus()).isEqualTo(TaskStatusUpdate.Status.RUNNING);
                    assertThat(taskStatusUpdate.getJobId()).isEqualTo("jobId");
                    assertThat(taskStatusUpdate.getTaskId()).isEqualTo("taskId");
                    assertThat(taskStatusUpdate.getErrorMessage()).isNull();

                    TaskStatusUpdate taskStatusUpdate2 = taskStatusUpdates.poll();
                    assertThat(taskStatusUpdate2.getStatus()).isEqualTo(TaskStatusUpdate.Status.COMPLETED);
                    assertThat(taskStatusUpdate2.getJobId()).isEqualTo("jobId");
                    assertThat(taskStatusUpdate2.getTaskId()).isEqualTo("taskId");
                    assertThat(taskStatusUpdate2.getErrorMessage()).isNull();

                });

    }


    @Test
    void sourceTask_feedsToMapTask_feedsToSink_worksOk() {

        // given

        // source
        Task<Void, SampleMessage> sourceTask = new Task<>("sourceTaskId", "jobId", "sourceOperatorId",
                Task.TaskType.SOURCE, 1, "sourceOperatorName", null, null);
        SourceFunction<SampleMessage> sourceFunction = new ListSourceFunction<>(
                List.of(new SampleMessage("messageId", "message"),
                        new SampleMessage("messageId2", "message2"),
                        new SampleMessage("messageId3", "message3")
                )
        );
        sourceTask.setOperator(sourceFunction);


        // process
        Task<SampleMessage, SampleMessage> mapTask = new Task<>("mapTaskId", "jobId", "mapOperatorId",
                Task.TaskType.PROCESS, 1, "mapOperatorName", null, null);

        MapFunction<SampleMessage, SampleMessage> mapFunction = new SampleMessageMapFunction();
        mapTask.setOperator(mapFunction);


        ExecutionGraph executionGraph = new ExecutionGraph("jobId");
        executionGraph.addOperator("sourceOperatorId", sourceFunction, "sourceTaskId", sourceTask);
        executionGraph.addOperator("mapOperatorId", mapFunction, "mapTaskId", mapTask);


        // sink
        // TODO

        // [source] ---> [map]
        executionGraph.connectOperators("sourceOperatorId", "mapOperatorId");


        ConcurrentLinkedQueue<TaskStatusUpdate> sourceTaskStatusUpdates = new ConcurrentLinkedQueue<>();
        TaskStatusUpdater sourceTaskStatusUpdater = sourceTaskStatusUpdates::add;
        TaskExecutor<Void, SampleMessage> sourceTaskExecutorUnderTest = new TaskExecutor<>(
                sourceTask, sourceTaskStatusUpdater, executionGraph
        );


        ConcurrentLinkedQueue<TaskStatusUpdate> mapTaskStatusUpdates = new ConcurrentLinkedQueue<>();
        TaskStatusUpdater mapTaskStatusUpdater = sourceTaskStatusUpdates::add;
        TaskExecutor<SampleMessage, SampleMessage> mapTaskExecutorUnderTest = new TaskExecutor<>(
                mapTask, mapTaskStatusUpdater, executionGraph
        );


        // when
        Thread mapTaskExecutorUnderTestExecutorThread = new Thread(() -> {
            mapTaskExecutorUnderTest.run();
        });
        mapTaskExecutorUnderTestExecutorThread.start();


        Thread sourceTaskExecutorUnderTestExecutorThread = new Thread(() -> {
            sourceTaskExecutorUnderTest.run();
        });
        sourceTaskExecutorUnderTestExecutorThread.start();


        // then
        Awaitility.await()
                .pollDelay(4, java.util.concurrent.TimeUnit.SECONDS)
                .pollInterval(Duration.ofSeconds(2))
                .atMost(16, java.util.concurrent.TimeUnit.SECONDS)
                .untilAsserted(() -> {

                    // --- START: SOURCE ASSERTIONS ---
                    assertThat(sourceTaskStatusUpdates).hasSize(2);

                    TaskStatusUpdate taskStatusUpdate = sourceTaskStatusUpdates.poll();
                    assertThat(taskStatusUpdate.getStatus()).isEqualTo(TaskStatusUpdate.Status.RUNNING);
                    assertThat(taskStatusUpdate.getJobId()).isEqualTo("jobId");
                    assertThat(taskStatusUpdate.getTaskId()).isEqualTo("sourceTaskId");
                    assertThat(taskStatusUpdate.getErrorMessage()).isNull();

                    TaskStatusUpdate taskStatusUpdate2 = sourceTaskStatusUpdates.poll();
                    assertThat(taskStatusUpdate2.getStatus()).isEqualTo(TaskStatusUpdate.Status.COMPLETED);
                    assertThat(taskStatusUpdate2.getJobId()).isEqualTo("jobId");
                    assertThat(taskStatusUpdate2.getTaskId()).isEqualTo("sourceTaskId");
                    assertThat(taskStatusUpdate2.getErrorMessage()).isNull();
                    // --- END: SOURCE ASSERTIONS ---




                });

    }


    public static class SampleMessageMapFunction implements MapFunction<SampleMessage, SampleMessage> {

        @Override
        public SampleMessage map(SampleMessage value) throws Exception {
            return new SampleMessage(
                    value.getMessageId().toUpperCase(),
                    value.getMessage().toUpperCase()
            );
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @EqualsAndHashCode
    @ToString
    public static class SampleMessage implements Serializable {
        private String messageId;
        private String message;
    }

}