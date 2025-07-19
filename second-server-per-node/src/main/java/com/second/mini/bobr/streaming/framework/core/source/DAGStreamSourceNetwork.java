package com.second.mini.bobr.streaming.framework.core.source;

import com.second.mini.bobr.streaming.framework.core.network.DAGNodeNetwork;
import com.second.mini.bobr.streaming.framework.core.topology.DAGManager;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.Socket;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

public class DAGStreamSourceNetwork<T> extends DAGNodeNetwork<T> {

    private final List<T> data;
    private final Iterator<T> iterator;
    private final String nextNodeName;

    public DAGStreamSourceNetwork(String nodeName,
                                  List<T> data, String nextNodeName,
                                  String hostname, int port) {
        super(nodeName, hostname, port);
        this.data = data;
        this.iterator = data.iterator();
        this.nextNodeName = nextNodeName;
    }

    @Override
    public void execute() {
        // Sending data to the next node
        while (iterator.hasNext()) {
            T item = iterator.next();

            String nextNodeAddress = DAGManager.getInstance().getNode(nextNodeName).getAddress();
            int nextNodePort = DAGManager.getInstance().getNode(nextNodeName).getPort();

            // Here we should connect to the next node and send the data
            try (Socket socket = new Socket(nextNodeAddress, nextNodePort)) { // next node's address and port
                sendData(socket, item);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    @Override
    public void snapshotState() {
    }

    @Override
    protected void loadState(Map<String, Object> stateByLabels) {
    }

    @Override
    public void process(T elem) {
        // no-op as it is a source.
    }


    @Override
    protected void handleConnection(Socket socket) {
        // Not needed for source
    }

}