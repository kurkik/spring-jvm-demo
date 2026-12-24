package com.github.pakisan.fulfilment.api.stomp;

import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.messaging.simp.SimpMessageSendingOperations;
import org.springframework.stereotype.Controller;

@Controller
@MessageMapping("fulfilment/demo1")
public class Demo1 {

    @MessageMapping("send")
    public void send(String message) {
//        SimpMessageSendingOperations
    }

}
