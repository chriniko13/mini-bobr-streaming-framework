package com.third.mini.bobr.framework.jobmanager;

public final class JobManagerBootstrap {

    public static void main(String[] args) throws InterruptedException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 8080;
        JobManager jobManager = new JobManager(port);
        jobManager.start();
    }
}
