package com.github.pakisan.orders.api.stomp

import org.springframework.messaging.handler.annotation.MessageMapping
import org.springframework.stereotype.Controller

@Controller
@MessageMapping("orders/demo1")
class Demo1 {

    @MessageMapping("send")
    fun send(message: String) {
    }
}
