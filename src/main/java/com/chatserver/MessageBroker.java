package com.chatserver;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.logging.Logger;

/**
 * MessageBroker implements the Producer-Consumer pattern.
 *
 * Producers  → ClientHandler threads call enqueue() to add messages
 * Consumer   → A dedicated broker thread polls the BlockingQueue and delivers messages
 *
 * This decouples message ingestion from delivery:
 *  - ClientHandlers are never blocked waiting for slow recipients
 *  - Zero message loss: BlockingQueue buffers pending deliveries
 */
public class MessageBroker implements Runnable {

    private static final Logger logger = Logger.getLogger(MessageBroker.class.getName());

    // Unbounded blocking queue — thread-safe, no explicit synchronization needed
    private final BlockingQueue<Message> messageQueue = new LinkedBlockingQueue<>();
    private final ConcurrentHashMap<String, ClientHandler> activeClients;
    private volatile boolean running = true;

    public MessageBroker(ConcurrentHashMap<String, ClientHandler> activeClients) {
        this.activeClients = activeClients;
    }

    /** Called by producer threads (ClientHandlers) */
    public void enqueue(Message message) {
        try {
            messageQueue.put(message);  // blocks only if queue is full (unbounded = never)
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.warning("MessageBroker enqueue interrupted.");
        }
    }

    /** Consumer loop — runs on dedicated broker thread */
    @Override
    public void run() {
        logger.info("MessageBroker consumer thread started.");
        while (running || !messageQueue.isEmpty()) {
            try {
                Message msg = messageQueue.poll(500, java.util.concurrent.TimeUnit.MILLISECONDS);
                if (msg != null) deliver(msg);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        logger.info("MessageBroker consumer thread stopped.");
    }

    private void deliver(Message msg) {
        switch (msg.getType()) {
            case BROADCAST:
                broadcastAll(msg);
                break;
            case PRIVATE:
                deliverPrivate(msg);
                break;
            default:
                logger.warning("Unknown message type: " + msg.getType());
        }
    }

    private void broadcastAll(Message msg) {
        activeClients.forEach((id, handler) -> {
            // Don't echo back to sender
            if (!id.equals(msg.getSenderId())) {
                handler.sendToClient(msg.getContent());
            }
        });
    }

    private void deliverPrivate(Message msg) {
        // Find target by username
        activeClients.values().stream()
                .filter(h -> h.getUsername().equalsIgnoreCase(msg.getTargetUsername()))
                .findFirst()
                .ifPresentOrElse(
                    h -> h.sendToClient(msg.getContent()),
                    () -> {
                        // Notify sender if target not found
                        ClientHandler sender = activeClients.get(msg.getSenderId());
                        if (sender != null) {
                            sender.sendToClient("ERROR: User '" + msg.getTargetUsername() + "' not found.");
                        }
                    }
                );
    }

    public void shutdown() {
        running = false;
    }
}
