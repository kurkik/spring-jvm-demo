package com.github.pakisan.fulfilment.pipeline.dto;

public record PaymentResult(String orderId, boolean approved) {
}
