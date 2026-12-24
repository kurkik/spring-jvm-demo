package com.github.pakisan.orders.pipeline.dto

data class OrderEvent(val orderId: String, val customer: String, val amount: Double)
