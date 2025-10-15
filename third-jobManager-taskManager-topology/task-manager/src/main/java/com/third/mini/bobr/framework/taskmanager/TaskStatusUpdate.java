package com.third.mini.bobr.framework.taskmanager;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.ToString;

/**
 * Represents an update to a task's status.
 */
@Data
@AllArgsConstructor
@EqualsAndHashCode
@ToString
public final class TaskStatusUpdate {

    private final String taskId;
    private final String jobId;
    private final Status status;
    private final String errorMessage;

    public enum Status {
        // non terminal states
        RUNNING,

        // terminal states
        COMPLETED, FAILED, CANCELED
    }

    public static TaskStatusUpdate running(String taskId, String jobId) {
        return new TaskStatusUpdate(taskId, jobId, Status.RUNNING, null);
    }

    public static TaskStatusUpdate completed(String taskId, String jobId) {
        return new TaskStatusUpdate(taskId, jobId, Status.COMPLETED, null);
    }

    public static TaskStatusUpdate failed(String taskId, String jobId, String errorMessage) {
        return new TaskStatusUpdate(taskId, jobId, Status.FAILED, errorMessage);
    }

    public static TaskStatusUpdate canceled(String taskId, String jobId) {
        return new TaskStatusUpdate(taskId, jobId, Status.CANCELED, null);
    }

    public boolean isFinalState() {
        return status == Status.COMPLETED
                || status == Status.FAILED
                || status == Status.CANCELED;
    }
}
