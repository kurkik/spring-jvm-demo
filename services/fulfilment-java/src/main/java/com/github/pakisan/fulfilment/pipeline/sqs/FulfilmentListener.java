package com.github.pakisan.fulfilment.pipeline.sqs;

import com.github.pakisan.fulfilment.pipeline.FulfilmentService;
import com.github.pakisan.fulfilment.pipeline.dto.OrderEvent;
import io.awspring.cloud.sqs.annotation.SqsListener;
import io.awspring.cloud.sqs.operations.SqsTemplate;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class FulfilmentListener {

    private final FulfilmentService fulfilmentService;
    private final SqsTemplate sqsTemplate;

    /**
     * Call-chain forward across protocols: Amazon SQS to Amazon SNS through {@link FulfilmentService}.
     */
    @SqsListener("${demo.sqs.fulfilment-queue}")
    public void fulfil(OrderEvent order) {
        fulfilmentService.fulfil(order);
    }

    /**
     * Direct forward: Amazon SQS to Amazon SQS.
     */
    @SqsListener(queueNames = "fulfilment-orders-returns", maxConcurrentMessages = "10", maxMessagesPerPoll = "5")
    public void onReturn(OrderEvent order) {
        sqsTemplate.send("fulfilment-orders-returns-archive", order);
    }

    /**
     * Orders cancelled by the orders service: the message is the order's id.
     */
    @SqsListener("fulfilment-orders-cancellations")
    public void onCancellation(String orderId) {
        log.info("Order {} was cancelled", orderId);
    }

}
