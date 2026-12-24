package com.github.pakisan.notifications.pipeline.dto

data class OrderEvent(val orderId: String, val customer: String, val amount: Double)
