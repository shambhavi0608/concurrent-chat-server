package com.chatserver;

/**
 * Immutable Message object passed through the BlockingQueue.
 */
public class Message {

    private final MessageType type;
    private final String senderId;
    private final String targetUsername; // null for broadcasts
    private final String content;

    public Message(MessageType type, String senderId, String targetUsername, String content) {
        this.type           = type;
        this.senderId       = senderId;
        this.targetUsername = targetUsername;
        this.content        = content;
    }

    public MessageType getType()           { return type; }
    public String getSenderId()            { return senderId; }
    public String getTargetUsername()      { return targetUsername; }
    public String getContent()             { return content; }

    @Override
    public String toString() {
        return "Message{type=" + type + ", sender=" + senderId
                + ", target=" + targetUsername + ", content='" + content + "'}";
    }
}
