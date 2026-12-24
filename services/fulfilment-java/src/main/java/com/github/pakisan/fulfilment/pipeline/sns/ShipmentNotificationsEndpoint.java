package com.github.pakisan.fulfilment.pipeline.sns;

import com.github.pakisan.fulfilment.pipeline.Destinations;
import com.github.pakisan.messaging.sns.ShipmentEvent;
import io.awspring.cloud.sns.annotation.endpoint.NotificationMessageMapping;
import io.awspring.cloud.sns.annotation.endpoint.NotificationSubscriptionMapping;
import io.awspring.cloud.sns.annotation.endpoint.NotificationUnsubscribeConfirmationMapping;
import io.awspring.cloud.sns.annotation.handlers.NotificationMessage;
import io.awspring.cloud.sns.annotation.handlers.NotificationSubject;
import io.awspring.cloud.sns.handlers.NotificationStatus;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Amazon SNS posts to this route.
 */
@Slf4j
@RestController
@RequestMapping("/public/sns/fulfilment/shipments")
@RequiredArgsConstructor
public class ShipmentNotificationsEndpoint {

    private final JmsTemplate jmsTemplate;

    @NotificationSubscriptionMapping
    public void confirm(NotificationStatus status) {
        status.confirmSubscription();
    }

    /**
     * Cross-protocol forward: Amazon SNS to JMS.
     */
    @NotificationMessageMapping
    public void onShipment(@NotificationSubject String subject, @NotificationMessage ShipmentEvent shipment) {
        jmsTemplate.convertAndSend(Destinations.JMS_DISPATCH, shipment);
    }

    @NotificationUnsubscribeConfirmationMapping
    public void unsubscribed(NotificationStatus status) {
        log.info("Unsubscribed from shipment notifications");
    }

}
