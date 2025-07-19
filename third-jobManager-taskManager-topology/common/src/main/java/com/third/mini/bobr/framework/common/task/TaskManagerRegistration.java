package com.third.mini.bobr.framework.common.task;

import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

@NoArgsConstructor
@Data
public final class TaskManagerRegistration implements Serializable {
    private String taskManagerId;
    private String address;

    public TaskManagerRegistration(String taskManagerId, String address) {
        this.taskManagerId = taskManagerId;
        this.address = address;
    }
}
