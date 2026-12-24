package com.github.pakisan.messaging.sns;

public record ShipmentEvent(String orderId, String address) {
}
