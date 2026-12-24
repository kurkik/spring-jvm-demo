package com.github.pakisan.messaging.sns;

/**
 * The Amazon SNS topics every service publishes to and listens on.
 */
public final class SnsTopics {

    public static final String SHIPMENTS = "shipments-events";
    public static final String SHIPMENTS_ORDERED = "shipments-ordered.fifo";
    public static final String SHIPMENTS_AUDIT = "shipments-audit-log";

    private SnsTopics() {
    }
}
