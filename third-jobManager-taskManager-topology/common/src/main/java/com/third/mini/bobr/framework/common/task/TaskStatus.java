package com.third.mini.bobr.framework.common.task;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

@NoArgsConstructor
@Data

@AllArgsConstructor
@Builder
public final class TaskStatus implements Serializable {

    private String taskId;
    private String jobId;

    private Task.TaskType type;

    private Status status;

    private String workerId; // Represents the id of assigned taskManager
    private String errorMessage;

    public enum Status {
        PENDING, RUNNING, COMPLETED, FAILED
    }

}
