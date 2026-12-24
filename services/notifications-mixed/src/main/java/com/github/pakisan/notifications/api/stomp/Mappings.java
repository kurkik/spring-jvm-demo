package com.github.pakisan.notifications.api.stomp;

import com.github.pakisan.notifications.api.dto.Notification;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.NonNull;
import org.springframework.messaging.handler.annotation.MessageExceptionHandler;
import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.messaging.simp.annotation.SendToUser;
import org.springframework.messaging.simp.annotation.SubscribeMapping;
import org.springframework.stereotype.Controller;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

@Slf4j
@Controller
@RequiredArgsConstructor
public class Mappings {

    private final SimpMessagingTemplate template;

    @SubscribeMapping("/notifications/notifications-1")
    public List<Notification> onSubscribeWithReturn() {
        return List.of(new Notification(
                UUID.randomUUID(),
                "Notification Title",
                "Notification Message",
                LocalDateTime.now(),
                false
        ));
    }

    @SubscribeMapping("/notifications/notifications-3")
    @SendTo("/topic/notifications/notifications-3")
    public List<Notification> onSubscribeWithSendToWithReturn() {
        return List.of(new Notification(
                UUID.randomUUID(),
                "Notification Title",
                "Notification Message",
                LocalDateTime.now(),
                false
        ));
    }

    @MessageMapping("/notifications/messages")
    @SendTo("/topic/notifications/messages")
    public String broadcastMessage(@NonNull String message) {
        return message;
    }

    @MessageMapping("/notifications/echo-messages")
    public String handleEchoMessage(@NonNull String message) {
        return message;
    }

    @MessageMapping("/notifications/private-messages")
    @SendToUser("/queue/notifications/private-messages")
    public String forwardMessage(@NonNull String message) {
        return message;
    }

    @MessageExceptionHandler
    public void onError(Exception error) {
        log.warn("Message handling failed", error);
    }

    public void sendMessage() {
        template.convertAndSend("/topic/notifications/events", "Hello World!");
        template.convertAndSendToUser("userId", "/queue/notifications/notifications", "msg");
    }

}