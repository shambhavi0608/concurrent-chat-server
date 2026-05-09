package com.chatserver;

import java.io.*;
import java.net.Socket;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;

/**
 * ClientHandler runs in its own thread (via ExecutorService).
 * Reads incoming messages from a client and enqueues them into MessageBroker.
 *
 * Protocol:
 *   JOIN:<username>          → register with a display name
 *   MSG:<text>               → broadcast to all clients
 *   PRIVATE:<targetUser>:<text> → private message to one client
 *   QUIT                     → disconnect gracefully
 */
public class ClientHandler implements Runnable {

    private static final Logger logger = Logger.getLogger(ClientHandler.class.getName());

    private final String clientId;
    private String username;
    private final Socket socket;
    private final ConcurrentHashMap<String, ClientHandler> activeClients;
    private final MessageBroker messageBroker;

    private BufferedReader in;
    private PrintWriter out;

    public ClientHandler(Socket socket,
                         ConcurrentHashMap<String, ClientHandler> activeClients,
                         MessageBroker messageBroker) {
        this.socket = socket;
        this.activeClients = activeClients;
        this.messageBroker = messageBroker;
        this.clientId = UUID.randomUUID().toString().substring(0, 8);
        this.username = "User-" + clientId;
    }

    @Override
    public void run() {
        try {
            in  = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            out = new PrintWriter(new OutputStreamWriter(socket.getOutputStream()), true);

            sendToClient("Welcome! Your ID: " + clientId
                    + ". Use JOIN:<name> to set your username.");

            String line;
            while ((line = in.readLine()) != null) {
                handleMessage(line.trim());
            }

        } catch (IOException e) {
            logger.info("Client " + username + " disconnected unexpectedly.");
        } finally {
            disconnect();
        }
    }

    private void handleMessage(String raw) throws ChatServerException {
        if (raw.isEmpty()) return;

        try {
            if (raw.startsWith("JOIN:")) {
                String newName = raw.substring(5).trim();
                if (newName.isEmpty()) throw new ChatServerException("Username cannot be empty.");
                String oldName = this.username;
                this.username = newName;
                messageBroker.enqueue(new Message(MessageType.BROADCAST,
                        clientId, null, "[" + oldName + " is now known as " + newName + "]"));

            } else if (raw.startsWith("MSG:")) {
                String text = raw.substring(4).trim();
                if (text.isEmpty()) throw new ChatServerException("Message body is empty.");
                messageBroker.enqueue(new Message(MessageType.BROADCAST, clientId, null,
                        username + ": " + text));

            } else if (raw.startsWith("PRIVATE:")) {
                String[] parts = raw.substring(8).split(":", 2);
                if (parts.length < 2) throw new ChatServerException("Invalid PRIVATE format. Use PRIVATE:<user>:<msg>");
                messageBroker.enqueue(new Message(MessageType.PRIVATE, clientId,
                        parts[0].trim(), username + " (private): " + parts[1].trim()));

            } else if (raw.equalsIgnoreCase("QUIT")) {
                disconnect();

            } else {
                sendToClient("Unknown command. Commands: JOIN:<name> | MSG:<text> | PRIVATE:<user>:<text> | QUIT");
            }
        } catch (ChatServerException e) {
            sendToClient("ERROR: " + e.getMessage());
        }
    }

    private void disconnect() {
        activeClients.remove(clientId);
        messageBroker.enqueue(new Message(MessageType.BROADCAST, clientId, null,
                "[" + username + " has left the chat]"));
        closeResources();
        logger.info("Client disconnected: " + username + " | Active: " + activeClients.size());
    }

    private void closeResources() {
        try {
            if (in != null)  in.close();
            if (out != null) out.close();
            if (socket != null && !socket.isClosed()) socket.close();
        } catch (IOException e) {
            logger.warning("Error closing resources for " + username);
        }
    }

    public void sendToClient(String message) {
        if (out != null) out.println(message);
    }

    public String getClientId()  { return clientId; }
    public String getUsername()  { return username; }
}
