package com.third.mini.bobr.framework.common.job;

import com.third.mini.bobr.framework.common.task.Task;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.util.List;

@NoArgsConstructor
@Data

@AllArgsConstructor
@Builder
public final class Job implements Serializable {

    private String jobId;

    private List<Task<?, ?>> tasks;
    private JobStatus status;

    public enum JobStatus {
        SUBMITTED, RUNNING, COMPLETED, FAILED
    }
}