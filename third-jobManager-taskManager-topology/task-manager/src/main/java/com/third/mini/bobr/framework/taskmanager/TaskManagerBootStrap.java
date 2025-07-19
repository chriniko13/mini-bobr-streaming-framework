package com.third.mini.bobr.framework.taskmanager;

public class TaskManagerBootStrap {

    public static void main(String[] args) throws InterruptedException, TaskManagerRegistrationToJobManagerFailureException {


        if (args.length < 3) {
            // Eg: localhost 8080 7070
            System.err.println("Usage: TaskManager <jobManagerHost> <jobManagerPort> <localPort>");
            System.exit(1);
        }

        String jobManagerHost = args[0];
        int jobManagerPort = Integer.parseInt(args[1]);
        int localPort = Integer.parseInt(args[2]);

        TaskManager taskManager = new TaskManager(jobManagerHost, jobManagerPort, localPort);
        taskManager.start();
    }
}
