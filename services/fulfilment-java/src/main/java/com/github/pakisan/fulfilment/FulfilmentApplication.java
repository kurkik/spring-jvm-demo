package com.github.pakisan.fulfilment;

import org.springframework.boot.SpringApplication;
import com.github.pakisan.messaging.sns.ShipmentPublisher;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

@SpringBootApplication
@Import(ShipmentPublisher.class)
public class FulfilmentApplication {

    public static void main(String[] args) {
        SpringApplication.run(FulfilmentApplication.class, args);
    }

}
