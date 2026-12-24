package com.github.pakisan.fulfilment.pipeline.dto;

public record OrderEvent(String orderId, String customer, double amount) {
}
