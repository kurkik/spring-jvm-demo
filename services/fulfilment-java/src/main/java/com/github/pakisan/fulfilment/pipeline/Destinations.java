package com.github.pakisan.fulfilment.pipeline;

/**
 * Destinations of the order pipeline that are written as constants. The configurable ones are
 * {@code demo.*} properties in {@code application.properties}.
 */
public final class Destinations {

    public static final String KAFKA_ORDERS_PAID = "fulfilment.orders.paid";
    public static final String KAFKA_ORDERS_ACCEPTED = "fulfilment.orders.accepted";
    public static final String KAFKA_ORDERS_VALIDATE = "fulfilment.orders.validate";
    public static final String KAFKA_ORDERS_VALIDATED = "fulfilment.orders.validate.results";

    public static final String RABBIT_PAYMENT_REQUESTS = "fulfilment.payments.requests";
    public static final String RABBIT_PAYMENT_AUDIT = "fulfilment.payments.audit";
    public static final String RABBIT_PAYMENTS_EXCHANGE = "fulfilment.payments.exchange";
    public static final String RABBIT_ARCHIVED_KEY = "fulfilment.payments.archived";

    public static final String JMS_DISPATCH = "fulfilment.shipping.dispatch";
    public static final String JMS_AUDIT = "fulfilment.shipping.audit";
    public static final String JMS_AUDIT_ARCHIVE = "fulfilment.shipping.audit.archive";

    public static final String PULSAR_ARCHIVE = "persistent://public/default/fulfilment.shipments.archive";

    public static final String STOMP_SHIPMENTS = "/topic/fulfilment/shipments";

    private Destinations() {
    }
}
