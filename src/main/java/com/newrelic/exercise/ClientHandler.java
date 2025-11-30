package com.newrelic.exercise;

import org.apache.commons.lang3.StringUtils;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

/**
 * Handles individual client connections on their own thread.
 * Reads input line by line and validates each one.
 */
public class ClientHandler implements Runnable {

    private final Socket _socket;
    private final NumberServer _server;

    public ClientHandler(Socket socket, NumberServer server) {
        this._socket = socket;
        this._server = server;
    }

    @Override
    public void run() {
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(_socket.getInputStream(), StandardCharsets.US_ASCII))) {

            String line;
            while ((line = reader.readLine()) != null) {
                // check for shutdown command first
                if (NumberServer.StopServerMessage.equals(line)) {
                    _server.RequestShutdown();
                    break;
                }

                // needs to be exactly 9 digits, no letters or symbols
                if (line.length() == 9 && StringUtils.isNumeric(line)) {
                    int value = Integer.parseInt(line);
                    _server.ProcessNumber(value);
                } else {
                    // spec says to close connection immediately if we get bad input
                    break;
                }
            }
        } catch (IOException ignored) {
            // socket probably closed, just cleanup and move on
        } finally {
            _server.OnClientDisconnected(_socket);
        }
    }
}
