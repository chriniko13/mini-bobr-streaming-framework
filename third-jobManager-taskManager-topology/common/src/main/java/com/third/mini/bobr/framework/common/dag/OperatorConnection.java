package com.third.mini.bobr.framework.common.dag;

import lombok.Getter;

/**
 * Represents a connection between two operators in the execution graph.
 */
public final class OperatorConnection {

    @Getter
    private final String sourceOperatorId;

    @Getter
    private final String targetOperatorId;

    public OperatorConnection(String sourceOperatorId, String targetOperatorId) {
        this.sourceOperatorId = sourceOperatorId;
        this.targetOperatorId = targetOperatorId;
    }

}
