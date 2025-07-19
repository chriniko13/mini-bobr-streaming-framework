package com.third.mini.bobr.framework.common.task;

import lombok.Data;
import lombok.NoArgsConstructor;

@NoArgsConstructor
@Data
public class TaskManagerRegistration {
    private String taskManagerId;
    private String address;

    public TaskManagerRegistration(String taskManagerId, String address) {
        this.taskManagerId = taskManagerId;
        this.address = address;
    }
}
