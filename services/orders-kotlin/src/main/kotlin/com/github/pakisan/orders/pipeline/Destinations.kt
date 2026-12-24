package com.github.pakisan.orders.pipeline

/**
 * Destinations of the order pipeline that are written as constants. The configurable ones are
 * `demo.*` properties in `application.properties`.
 */
object Destinations {
    const val KAFKA_ORDERS_PAID = "orders.paid"
    const val KAFKA_ORDERS_ACCEPTED = "orders.accepted"
    const val KAFKA_ORDERS_VALIDATE = "orders.validate"
    const val KAFKA_ORDERS_VALIDATED = "orders.validate.results"

    const val RABBIT_PAYMENT_REQUESTS = "orders.payments.requests"
    const val RABBIT_PAYMENT_AUDIT = "orders.payments.audit"
    const val RABBIT_PAYMENTS_EXCHANGE = "orders.payments.exchange"
    const val RABBIT_ARCHIVED_KEY = "orders.payments.archived"

    const val JMS_DISPATCH = "orders.shipping.dispatch"
    const val JMS_AUDIT = "orders.shipping.audit"
    const val JMS_AUDIT_ARCHIVE = "orders.shipping.audit.archive"

    const val PULSAR_ARCHIVE = "persistent://public/default/orders.shipments.archive"

    const val STOMP_SHIPMENTS = "/topic/orders/shipments"
}
