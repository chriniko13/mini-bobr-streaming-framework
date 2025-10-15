package com.third.mini.bobr.framework.common.dag;

import com.third.mini.bobr.framework.common.operator.Operator;
import com.third.mini.bobr.framework.common.task.Task;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Represents the execution graph of a streaming job.
 * Manages the topology of operators and their relationships.
 */
@RequiredArgsConstructor
public final class ExecutionGraph {

    @Getter
    private final String jobId;

    // Maps operator ID to its operator instance
    private final Map<String, Operator<?, ?>> operators = new ConcurrentHashMap<>();

    // Maps operator ID to its downstream operator IDs
    private final Map<String, Set<String>> operatorOutputs = new ConcurrentHashMap<>();
    // Maps operator ID to its upstream operator ID
    private final Map<String, Set<String>> operatorsInputs = new ConcurrentHashMap<>();

    // Maps operator ID to its task ID
    private final Map<String, String> operatorToTask = new ConcurrentHashMap<>();
    // Maps task ID to its operator ID
    private final Map<String, String> taskToOperator = new ConcurrentHashMap<>();

    private final Map<String, Task<?, ?>> tasksById = new ConcurrentHashMap<>();

    /**
     * Adds an operator to the execution graph.
     *
     * @param operatorId Unique identifier for the operator
     * @param operator   The operator instance
     * @param taskId     The task ID associated with this operator
     */
    public void addOperator(String operatorId, Operator<?, ?> operator,
                            String taskId, Task<?, ?> task) {
        operators.put(operatorId, operator);
        //
        operatorOutputs.putIfAbsent(operatorId, new HashSet<>());
        //
        operatorToTask.put(operatorId, taskId);
        taskToOperator.put(taskId, operatorId);
        //
        if (!Objects.equals(taskId, task.getTaskId())) {
            throw new IllegalStateException("Task ID mismatch: " + taskId + " != " + task.getTaskId());
        }
        tasksById.put(taskId, task);
    }

    /**
     * Connects two operators in the execution graph.
     *
     * @param fromOperatorId The source operator ID
     * @param toOperatorId   The target operator ID
     */
    public void connectOperators(String fromOperatorId, String toOperatorId) {
        operatorOutputs.computeIfAbsent(fromOperatorId, k -> new HashSet<>()).add(toOperatorId);
        operatorsInputs.computeIfAbsent(toOperatorId, k -> new HashSet<>()).add(fromOperatorId);
    }

    /**
     * Gets the next operator in the execution graph for a given operator.
     *
     * @param operatorId The source operator ID
     * @return The next operator and its ID, or empty if there is no next operator
     */
    public List<Operator<?, ?>> getNextOperator(String operatorId) {
        final Set<String> nextOperatorIds = operatorOutputs.getOrDefault(operatorId, Collections.emptySet());
        if (nextOperatorIds.isEmpty()) {
            return Collections.emptyList();
        }

        return nextOperatorIds.stream()
                .map(operators::get)
                .collect(Collectors.toList());
    }

    /**
     * Gets the operator ID for a given task ID.
     */
    public Optional<String> getOperatorIdForTask(String taskId) {
        return Optional.ofNullable(taskToOperator.get(taskId));
    }

    /**
     * Gets the task ID for a given operator ID.
     */
    public Optional<String> getTaskIdForOperator(String operatorId) {
        return Optional.ofNullable(operatorToTask.get(operatorId));
    }

    /**
     * Gets the input connections for a given operator.
     *
     * @param operatorId The operator ID
     * @return List of input connections
     */
    public List<OperatorConnection> getOperatorInputs(String operatorId) {
        return operatorsInputs.getOrDefault(operatorId, Collections.emptySet())
                .stream()
                .map(sourceId -> new OperatorConnection(sourceId, operatorId))
                .collect(Collectors.toList());
    }

    /**
     * Gets the output connections for a given operator.
     *
     * @param operatorId The operator ID
     * @return List of output connections
     */
    public List<OperatorConnection> getOperatorOutputs(String operatorId) {
        return operatorOutputs.getOrDefault(operatorId, Collections.emptySet())
                .stream()
                .map(targetId -> new OperatorConnection(operatorId, targetId))
                .collect(Collectors.toList());
    }

    /**
     * Gets the task for a given operator ID.
     *
     * @param operatorId The operator ID
     * @return Optional containing the task if found
     */
    public Optional<Task<?, ?>> getTaskForOperator(String operatorId) {
        // This method needs to be implemented based on how tasks are stored
        // For now, returning empty as the Task storage mechanism isn't clear

        String taskId = operatorToTask.get(operatorId);
        if (taskId == null) {
            throw new IllegalStateException("Task not found for operatorId " + operatorId);
        }

        Task<?, ?> task = tasksById.get(taskId);
        if (task == null) {
            throw new IllegalStateException("Task not found for taskId " + taskId);
        }

        return Optional.of(task);
    }
}
