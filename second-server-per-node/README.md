## Mini Bobr Streaming Framework (Second Gen/Approach)



### Contents
- [Task Distribution among multiple JVM processes](#task-distribution-among-multiple-jvm-processes)
- [Overview of Windowing](#overview-of-windowing)
- [Enhancements Overview - Work in Progress (WIP)](#enhancements-overview---work-in-progress-wip)



### Description
A second approach, which each DAG Node spawns a socket server and listens for incoming requests.
Not very pragmatic approach but it gives a better understanding before we move to concepts like JobManager
and TaskManager, as each DAG Node can run in a separate JVM process, hence we can scale a little bit.




### Task Distribution among multiple JVM processes
Enhancing the basic streaming framework to support a Directed Acyclic Graph (DAG) 
for logical topology and transitioning to physical topology involves several steps. 
This extension will enable task distribution among multiple JVM processes, 
facilitating parallel processing.



### Overview of Windowing
- Window Types: Support for different window types such as:
    - Time-based Windows: Group data based on time intervals (fixed, sliding).
    - Count-based Windows: Group data based on a fixed number of events.
- Window Management: Create a management system to handle the creation and processing of windows.
- Data Aggregation: Define aggregation functions to operate on the data within the windows.
- Triggering Mechanism: Implement a triggering mechanism to determine when to emit results from a window.




### Enhancements Overview - Work in Progress (WIP)
- DONE
  - DAG Structure: Define a class to represent a DAG where nodes represent operations (sources, processors, sinks).
  
  - Execution Environment: Modify the execution environment to handle the DAG and manage the execution of tasks.
  
  - Serialization: Implement a mechanism for serializing the data being passed between nodes to allow for inter-process communication.
  
  - Networking: Use sockets or a message broker (like Apache Kafka) to facilitate communication between different JVM processes.
  
  - First Version of Task Distribution:
    - The provided architecture is suitable for parallel execution in distributed environments. Here’s how it works:
      - Each node operates as a server listening for incoming connections on designated ports.
      - Each node can handle multiple connections and process data concurrently by creating new threads for each connection.
      - This architecture allows you to run different nodes (source, processor, sink) in separate JVMs or on different machines.
  
  - Windowing: Support time or count-based windows for batch processing.
    - Complex Windowing: Implement more complex windowing strategies like sliding and session windows [TODO]

  - Advanced Operators: Add support for various stream operators (filtering, aggregating, joining streams).
    - connect
    - map
    - flatMap
    - filter
    - aggregate
    - aggregateWithWindow
    - join streams by condition
    - partitionBy/keyBy

  - Checkpointing is crucial for fault tolerance and state recovery in case of failures. 
  A checkpoint captures the state of the stream processing 
  nodes at regular intervals, allowing the system to restart from a known consistent state if a failure occurs.
    - Components to Add:
      - Checkpoint Manager: A class that coordinates the saving and restoring of checkpoints.
      - Node State: Each node will store its state and save it to a checkpoint.
      - Checkpoint Trigger: A mechanism to trigger checkpoints (e.g., time-based or event-based).
      - Recovery Mechanism: A system that reloads the state from the checkpoint when needed.



