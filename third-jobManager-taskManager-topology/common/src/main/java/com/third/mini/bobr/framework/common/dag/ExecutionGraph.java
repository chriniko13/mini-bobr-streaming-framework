package com.third.mini.bobr.framework.common.dag;

import com.third.mini.bobr.framework.common.operator.Operator;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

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
    
    // Maps operator ID to its task ID
    private final Map<String, String> operatorToTask = new ConcurrentHashMap<>();
    
    // Maps task ID to its operator ID
    private final Map<String, String> taskToOperator = new ConcurrentHashMap<>();

    /**
     * Adds an operator to the execution graph.
     * 
     * @param operatorId Unique identifier for the operator
     * @param operator The operator instance
     * @param taskId The task ID associated with this operator
     */
    public void addOperator(String operatorId, Operator<?, ?> operator, String taskId) {
        operators.put(operatorId, operator);
        operatorOutputs.putIfAbsent(operatorId, new HashSet<>());
        operatorToTask.put(operatorId, taskId);
        taskToOperator.put(taskId, operatorId);
    }
    
    /**
     * Connects two operators in the execution graph.
     * 
     * @param fromOperatorId The source operator ID
     * @param toOperatorId The target operator ID
     */
    public void connectOperators(String fromOperatorId, String toOperatorId) {
        operatorOutputs.computeIfAbsent(fromOperatorId, k -> new HashSet<>()).add(toOperatorId);
    }
    
    /**
     * Gets the next operator in the execution graph for a given operator.
     * 
     * @param operatorId The source operator ID
     * @return The next operator and its ID, or empty if there is no next operator
     */
    public Optional<Map.Entry<String, Operator<?, ?>>> getNextOperator(String operatorId) {
        Set<String> nextOperatorIds = operatorOutputs.getOrDefault(operatorId, Collections.emptySet());
        if (nextOperatorIds.isEmpty()) {
            return Optional.empty();
        }
        
        // For now, we'll just return the first downstream operator
        // In a more advanced implementation, we might handle multiple outputs
        String nextId = nextOperatorIds.iterator().next();
        return Optional.of(Map.entry(nextId, operators.get(nextId)));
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
}
