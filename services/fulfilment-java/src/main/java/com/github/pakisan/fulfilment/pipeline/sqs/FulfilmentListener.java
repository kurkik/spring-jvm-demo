package com.github.pakisan.fulfilment.pipeline.sqs;

import com.github.pakisan.fulfilment.pipeline.FulfilmentService;
import com.github.pakisan.fulfilment.pipeline.dto.OrderEvent;
import io.awspring.cloud.sqs.annotation.SqsListener;
import io.awspring.cloud.sqs.operations.SqsTemplate;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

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
        fulfilmentService.returned(order);
    }

}
