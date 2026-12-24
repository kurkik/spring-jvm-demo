package com.github.pakisan.messaging.sns;

/**
 * The Amazon SNS topics every service publishes to and listens on.
 */
public final class SnsTopics {

    public static final String SHIPMENTS = "shipments-events";
    public static final String SHIPMENTS_ORDERED = "shipments-ordered.fifo";
    public static final String SHIPMENTS_AUDIT = "shipments-audit";
    public static final String SHIPMENTS_RETURNED = "shipments-returned";
    public static final String SHIPMENTS_DELAYED = "shipments.delayed";

    private SnsTopics() {
    }
}
