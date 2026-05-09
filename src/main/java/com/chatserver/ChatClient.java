package com.chatserver;

import java.io.*;
import java.net.Socket;
import java.util.Scanner;

/**
 * Simple terminal-based ChatClient for testing the server.
 * Run multiple instances to simulate concurrent clients.
 *
 * Usage: java com.chatserver.ChatClient
 */
public class ChatClient {

    private static final String HOST = "localhost";
    private static final int    PORT = 9090;

    public static void main(String[] args) {
        System.out.println("Connecting to ChatServer at " + HOST + ":" + PORT + "...");

        try (Socket socket = new Socket(HOST, PORT);
             BufferedReader in  = new BufferedReader(new InputStreamReader(socket.getInputStream()));
             PrintWriter    out = new PrintWriter(new OutputStreamWriter(socket.getOutputStream()), true);
             Scanner scanner    = new Scanner(System.in)) {

            System.out.println("Connected! Commands: JOIN:<name> | MSG:<text> | PRIVATE:<user>:<text> | QUIT");

            // Background thread to read incoming messages from server
            Thread readerThread = new Thread(() -> {
                try {
                    String serverMsg;
                    while ((serverMsg = in.readLine()) != null) {
                        System.out.println("[SERVER] " + serverMsg);
                    }
                } catch (IOException e) {
                    System.out.println("Disconnected from server.");
                }
            }, "Client-Reader");
            readerThread.setDaemon(true);
            readerThread.start();

            // Main thread handles user input
            while (scanner.hasNextLine()) {
                String input = scanner.nextLine().trim();
                out.println(input);
                if (input.equalsIgnoreCase("QUIT")) break;
            }

        } catch (IOException e) {
            System.err.println("Could not connect to server: " + e.getMessage());
        }
    }
}
