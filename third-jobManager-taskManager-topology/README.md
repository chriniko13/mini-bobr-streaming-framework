## Mini Bobr Streaming Framework (Third Gen/Approach)


### Description
To build a more realistic task distribution framework akin to how real distributed stream processing frameworks 
like Apache Flink work, we need to introduce two key components:

- JobManager:
    Responsible for receiving the logical topology (the DAG), 
    converting it into a physical plan, managing the tasks, scheduling them, 
    and distributing them across available TaskManagers.
    It tracks the progress, failures, and lifecycle of jobs, and orchestrates recovery in case of task failure.

- TaskManager:
    Executes the tasks assigned by the JobManager. 
    Each TaskManager will execute multiple tasks depending on resource availability and parallelism requirements.
    TaskManagers report the progress of tasks back to the JobManager and handle data transfer between tasks
    (if tasks on different TaskManagers communicate).


### Key Components for This Infrastructure

- Job Submission: The user submits the DAG (logical topology) to the JobManager, which materializes the DAG into tasks (physical topology).
- Task Distribution: The JobManager splits the DAG into tasks and assigns them to TaskManagers for execution.
- Task Execution: TaskManagers execute the assigned tasks in parallel.
- Task Monitoring: JobManager monitors task execution and handles task failures, reassigning failed tasks if necessary.
- Communication: The TaskManagers need to be able to communicate with each other if required by the physical topology (e.g., shuffle or network transfers).



### Infrastructure Design

Let's implement this in stages. Here's the infrastructure overview:

- JobManager:
    - Accepts DAG submission, materializes tasks, manages scheduling, assigns tasks to TaskManagers, and monitors execution.
- TaskManager:
    - Executes tasks assigned by the JobManager, manages task-level parallelism, and communicates task execution status to JobManager.
- Task Distribution:
    - Each task is distributed across multiple TaskManagers based on parallelism, availability of TaskManagers, and the overall resource constraints.