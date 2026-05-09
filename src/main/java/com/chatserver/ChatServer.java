package com.chatserver;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * Concurrent Multi-Client Chat Server
 * Handles 50+ simultaneous clients via a fixed thread pool (ExecutorService).
 *
 * Architecture:
 *  - ServerSocket listens for incoming TCP connections
 *  - Each client is handled by a ClientHandler (Runnable) submitted to the thread pool
 *  - ConcurrentHashMap stores active client sessions (thread-safe)
 *  - BlockingQueue in MessageBroker decouples message ingestion from delivery
 *
 * @author Shambhavi Trivedi
 */
public class ChatServer {

    private static final int PORT = 9090;
    private static final int THREAD_POOL_SIZE = 50;
    private static final Logger logger = Logger.getLogger(ChatServer.class.getName());

    // Thread-safe map: clientId -> ClientHandler
    private final ConcurrentHashMap<String, ClientHandler> activeClients = new ConcurrentHashMap<>();

    private final ExecutorService threadPool = Executors.newFixedThreadPool(THREAD_POOL_SIZE);
    private final MessageBroker messageBroker;
    private volatile boolean running = true;

    public ChatServer() {
        this.messageBroker = new MessageBroker(activeClients);
        // Start the broker's delivery thread
        Thread brokerThread = new Thread(messageBroker, "MessageBroker-Thread");
        brokerThread.setDaemon(true);
        brokerThread.start();
    }

    public void start() {
        logger.info("ChatServer starting on port " + PORT);
        Runtime.getRuntime().addShutdownHook(new Thread(this::shutdown));

        try (ServerSocket serverSocket = new ServerSocket(PORT)) {
            serverSocket.setSoTimeout(1000); // allows graceful loop exit
            logger.info("Server ready. Waiting for connections...");

            while (running) {
                try {
                    Socket clientSocket = serverSocket.accept();
                    ClientHandler handler = new ClientHandler(clientSocket, activeClients, messageBroker);
                    activeClients.put(handler.getClientId(), handler);
                    threadPool.submit(handler);
                    logger.info("New client connected: " + handler.getClientId()
                            + " | Active clients: " + activeClients.size());
                } catch (java.net.SocketTimeoutException ignored) {
                    // Timeout used to re-check running flag — not an error
                }
            }
        } catch (IOException e) {
            if (running) {
                logger.severe("Server error: " + e.getMessage());
            }
        }
    }

    private void shutdown() {
        logger.info("Shutting down server gracefully...");
        running = false;
        messageBroker.shutdown();
        threadPool.shutdown();
        try {
            if (!threadPool.awaitTermination(5, TimeUnit.SECONDS)) {
                threadPool.shutdownNow();
            }
        } catch (InterruptedException e) {
            threadPool.shutdownNow();
            Thread.currentThread().interrupt();
        }
        logger.info("Server shut down cleanly.");
    }

    public static void main(String[] args) {
        new ChatServer().start();
    }
}
