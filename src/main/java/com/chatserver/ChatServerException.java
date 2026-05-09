package com.chatserver;

/**
 * Custom checked exception for chat server protocol violations.
 * Demonstrates custom exception hierarchy.
 */
public class ChatServerException extends Exception {

    public ChatServerException(String message) {
        super(message);
    }

    public ChatServerException(String message, Throwable cause) {
        super(message, cause);
    }
}
