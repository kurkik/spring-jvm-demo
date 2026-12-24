package com.github.pakisan.notifications.pipeline.sns

import com.github.pakisan.notifications.pipeline.Destinations
import com.github.pakisan.messaging.sns.ShipmentEvent
import io.awspring.cloud.sns.annotation.endpoint.NotificationMessageMapping
import io.awspring.cloud.sns.annotation.endpoint.NotificationSubscriptionMapping
import io.awspring.cloud.sns.annotation.endpoint.NotificationUnsubscribeConfirmationMapping
import io.awspring.cloud.sns.annotation.handlers.NotificationMessage
import io.awspring.cloud.sns.annotation.handlers.NotificationSubject
import io.awspring.cloud.sns.handlers.NotificationStatus
import org.slf4j.LoggerFactory
import org.springframework.jms.core.JmsTemplate
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController

/**
 * Amazon SNS posts to this route.
 */
@RestController
@RequestMapping("/public/sns/notifications/shipments")
class ShipmentNotificationsEndpoint(private val jmsTemplate: JmsTemplate) {

    private val log = LoggerFactory.getLogger(javaClass)

    @NotificationSubscriptionMapping
    fun confirm(status: NotificationStatus) {
        status.confirmSubscription()
    }

    /**
     * Cross-protocol forward: Amazon SNS to JMS.
     */
    @NotificationMessageMapping
    fun onShipment(@NotificationSubject subject: String, @NotificationMessage shipment: ShipmentEvent) {
        jmsTemplate.convertAndSend(Destinations.JMS_DISPATCH, shipment)
    }

    @NotificationUnsubscribeConfirmationMapping
    fun unsubscribed(status: NotificationStatus) {
        log.info("Unsubscribed from shipment notifications")
    }
}
