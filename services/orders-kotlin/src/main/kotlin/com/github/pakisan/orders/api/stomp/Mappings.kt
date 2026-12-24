package com.github.pakisan.orders.api.stomp

import com.github.pakisan.orders.api.dto.Notification
import org.slf4j.LoggerFactory
import org.springframework.messaging.handler.annotation.MessageExceptionHandler
import org.springframework.messaging.handler.annotation.MessageMapping
import org.springframework.messaging.handler.annotation.SendTo
import org.springframework.messaging.simp.SimpMessagingTemplate
import org.springframework.messaging.simp.annotation.SendToUser
import org.springframework.messaging.simp.annotation.SubscribeMapping
import org.springframework.stereotype.Controller
import java.time.LocalDateTime
import java.util.UUID

@Controller
class Mappings(private val template: SimpMessagingTemplate) {

    private val log = LoggerFactory.getLogger(javaClass)

    @SubscribeMapping("/orders/notifications-1")
    fun onSubscribeWithReturn(): List<Notification> = listOf(notification())

    @SubscribeMapping("/orders/notifications-3")
    @SendTo("/topic/orders/notifications-3")
    fun onSubscribeWithSendToWithReturn(): List<Notification> = listOf(notification())

    @MessageMapping("/orders/messages")
    @SendTo("/topic/orders/messages")
    fun broadcastMessage(message: String): String = message

    @MessageMapping("/orders/echo-messages")
    fun handleEchoMessage(message: String): String = message

    @MessageMapping("/orders/private-messages")
    @SendToUser("/queue/orders/private-messages")
    fun forwardMessage(message: String): String = message

    @MessageExceptionHandler
    fun onError(error: Exception) {
        log.warn("Message handling failed", error)
    }

    fun sendMessage() {
        template.convertAndSend("/topic/orders/events", "Hello World!")
        template.convertAndSendToUser("userId", "/queue/orders/notifications", "msg")
    }

    private fun notification() = Notification(
        UUID.randomUUID(),
        "Notification Title",
        "Notification Message",
        LocalDateTime.now(),
        false,
    )
}
