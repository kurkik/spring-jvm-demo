package com.github.pakisan.notifications.pipeline

/**
 * Destinations of the order pipeline that are written as constants. The configurable ones are
 * `demo.*` properties in `application.properties`.
 */
object Destinations {
    const val KAFKA_ORDERS_PAID = "notifications.orders.paid"
    const val KAFKA_ORDERS_ACCEPTED = "notifications.orders.accepted"
    const val KAFKA_ORDERS_VALIDATE = "notifications.orders.validate"
    const val KAFKA_ORDERS_VALIDATED = "notifications.orders.validate.results"

    const val RABBIT_PAYMENT_REQUESTS = "notifications.payments.requests"
    const val RABBIT_PAYMENT_AUDIT = "notifications.payments.audit"
    const val RABBIT_PAYMENTS_EXCHANGE = "notifications.payments.exchange"
    const val RABBIT_ARCHIVED_KEY = "notifications.payments.archived"

    const val JMS_DISPATCH = "notifications.shipping.dispatch"
    const val JMS_AUDIT = "notifications.shipping.audit"
    const val JMS_AUDIT_ARCHIVE = "notifications.shipping.audit.archive"

    const val PULSAR_ARCHIVE = "persistent://public/default/notifications.shipments.archive"

    const val STOMP_SHIPMENTS = "/topic/notifications/shipments"
}
