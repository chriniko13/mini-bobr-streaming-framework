package com.second.mini.bobr.streaming.framework.core.network;

import com.fasterxml.jackson.core.type.TypeReference;
import com.second.mini.bobr.streaming.framework.core.message.StreamData;
import com.second.mini.bobr.streaming.framework.core.serialization.SerializationUtil;
import com.second.mini.bobr.streaming.framework.core.topology.DAGNode;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;

public abstract class DAGNodeNetwork<T> extends DAGNode<T> {

    private final String nodeName;
    private final String hostname;
    private final int port;

    private Thread serverThread;
    private ServerSocket serverSocket;

    public DAGNodeNetwork(String nodeName, String hostname, int port) {
        this.nodeName = nodeName;
        this.hostname = hostname;
        this.port = port;

        startServer(hostname, port);
    }

    @Override
    public String nodeName() {
        return nodeName;
    }

    private void startServer(String hostname, int port) {
        serverThread = new Thread(() -> {
            try {
                serverSocket = new ServerSocket(port);

                while (!Thread.currentThread().isInterrupted()) {
                    Socket socket = serverSocket.accept();
                    handleConnection(socket);
                }
            } catch (SocketException e) {
                if (!"Socket closed".equals(e.getMessage())) {
                    throw new UncheckedIOException(e);
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
        serverThread.start();
    }

    @Override
    public void close() {
        super.close();
        try {
            serverSocket.close();
        } catch (IOException ignored) {
        }
        serverThread.interrupt();
    }

    protected abstract void handleConnection(Socket socket);

    protected <E> void sendData(Socket socket, E data) throws IOException {
        try (PrintWriter out = new PrintWriter(socket.getOutputStream(), true)) {
            out.println(SerializationUtil.serialize(data));
        }
    }

    protected T receiveData(Socket socket, Class<T> clazz) throws IOException {
        final String jsonData;
        try (BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()))) {
            jsonData = in.readLine();
        }
        return SerializationUtil.deserialize(jsonData, clazz);
    }

    protected <K, T> StreamData<K, T> receiveDataStreamData(Socket socket, TypeReference<StreamData<K, T>> clazz) throws IOException {
        final String jsonData;
        try (BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()))) {
            jsonData = in.readLine();
        }
        return SerializationUtil.deserializeStreamData(jsonData, clazz);
    }

    @Override
    public String getAddress() {
        return hostname;
    }

    @Override
    public int getPort() {
        return port;
    }
}
