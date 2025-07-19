package com.second.mini.bobr.streaming.framework.core.checkpoint;

import lombok.extern.slf4j.Slf4j;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
public class CheckpointManager {

    private static final String ROOT_CHECKPOINTING_DIR = "/Users/foobar/IdeaProjects/mini-bobr-streaming-framework/checkpointing/";

    private static CheckpointManager instance;

    private final ConcurrentHashMap<String, Map<String, Object>> stateByNodeIdAndByStateLabel
            = new ConcurrentHashMap<>();  // Store states of nodes

    private CheckpointManager() {
    }

    public synchronized static CheckpointManager getInstance() {
        if (instance == null) {
            instance = new CheckpointManager();
        }
        return instance;
    }

    private static String getNodeCheckpointingFile(String nodeId) {
        return ROOT_CHECKPOINTING_DIR + "checkpoint_" + nodeId + ".ser";
    }

    // Save the state of a node
    public void saveCheckpoint(String nodeId, String label, Object state) {
        stateByNodeIdAndByStateLabel.get(nodeId).put(label, state);

        final String nodeCheckpointingFile = getNodeCheckpointingFile(nodeId);

        saveStateToFile(nodeId, stateByNodeIdAndByStateLabel.get(nodeId), nodeCheckpointingFile);
    }

    // Load the state of a node
    public Map<String, Object> loadCheckpoint(String nodeId) {

        final String nodeCheckpointingFile = getNodeCheckpointingFile(nodeId);

        final boolean fileExists = Files.exists(Paths.get(nodeCheckpointingFile));
        if (!fileExists) {
            ConcurrentHashMap<String, Object> newStateByLabels = new ConcurrentHashMap<>();
            saveStateToFile(nodeId, newStateByLabels, nodeCheckpointingFile);

            stateByNodeIdAndByStateLabel.put(nodeId, newStateByLabels);

        } else {
            Map<String, Object> existingStateByLabels = loadStateFromFile(nodeId, nodeCheckpointingFile);

            stateByNodeIdAndByStateLabel.put(nodeId, existingStateByLabels);
        }

        return stateByNodeIdAndByStateLabel.get(nodeId);
    }

    private static void saveStateToFile(String nodeId,
                                        Map<String, Object> stateByLabelsForNode,
                                        String nodeCheckpointingFile) {
        try (FileOutputStream fileOut = new FileOutputStream(nodeCheckpointingFile);
             ObjectOutputStream out = new ObjectOutputStream(fileOut)) {
            out.writeObject(stateByLabelsForNode);
            log.info("Checkpoint saved for node: {}, state: '{}'", nodeId, stateByLabelsForNode);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Map<String, Object> loadStateFromFile(String nodeId, String nodeCheckpointingFile) {
        try (FileInputStream fileIn = new FileInputStream(nodeCheckpointingFile);
             ObjectInputStream in = new ObjectInputStream(fileIn)) {

            @SuppressWarnings("unchecked")
            Map<String, Object> stateByLabel = (Map<String, Object>) in.readObject();

            log.info("Checkpoint loaded for node: {}, stateByLabel: '{}'", nodeId, stateByLabel);

            return stateByLabel;

        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (ClassNotFoundException e) {
            throw new RuntimeException(e);
        }
    }
}
