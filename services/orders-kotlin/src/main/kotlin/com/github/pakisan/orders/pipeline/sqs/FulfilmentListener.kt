package com.github.pakisan.orders.pipeline.sqs

import com.github.pakisan.orders.pipeline.FulfilmentService
import com.github.pakisan.orders.pipeline.dto.OrderEvent
import io.awspring.cloud.sqs.annotation.SqsListener
import io.awspring.cloud.sqs.operations.SqsTemplate
import org.springframework.stereotype.Component

@Component
class FulfilmentListener(
    private val fulfilmentService: FulfilmentService,
    private val sqsTemplate: SqsTemplate,
) {

    /**
     * Call-chain forward across protocols: Amazon SQS to Amazon SNS through [FulfilmentService].
     */
    @SqsListener("\${demo.sqs.fulfilment-queue}")
    fun fulfil(order: OrderEvent) {
        fulfilmentService.fulfil(order)
    }

    /**
     * Direct forward: Amazon SQS to Amazon SQS.
     */
    @SqsListener(queueNames = ["orders-returns"], maxConcurrentMessages = "10", maxMessagesPerPoll = "5")
    fun onReturn(order: OrderEvent) {
        sqsTemplate.send("orders-returns-archive", order)
        sqsTemplate.send("fulfilment-orders-cancellations", order.orderId)
    }
}
