# Findings

What Kurkik Review (`kurkikr` 1.0.0-eap.1) reports on this repository: on `main`, then on each `test/*` branch compared
with `main` (`kurkikr diff --base main`), and what it does not get right yet.

## `main`

No findings. Java, Kotlin and the shared `messaging-sns` library are read together: a call from a service into the
library is followed to the SNS topic it publishes to.

## `test/add-sqs-order-cancellations`

Orders (Kotlin) sends the ids of cancelled orders; fulfilment (Java) reads them.

- API: **2 added**, SQS send and receive `fulfilment-orders-cancellations`, one in Kotlin, one in Java.
- No findings.

## `test/update-sns-audit-topic`

The library renames the audit topic, and two services start auditing every shipment.

- API: **1 changed**, the library's SNS publish: `shipments-audit` → `shipments-audit-log`.
- No findings.

## `test/remove-order-paid-listener`

Fulfilment (Java) and orders (Kotlin) stop listening for paid orders, so no paid order is queued for shipping.

- API: **4 removed**, two Kafka listeners and two SQS sends.
- No findings. Removing a listener is not a mistake in the code that remains, which is why the diff matters.
- Fulfilment's topic is `fulfilment.orders.paid`, and its queue `fulfilment-orders-fulfilment`. Both are reported under
  the orders service's names; see [Current limits](#current-limits).

## `test/add-kafka-listener-with-problems`

A new listener in Java, a consumer group copied in Kotlin, a setting broken in Java.

- API: **1 added**, Kafka receive `fulfilment.orders.refunded`; **2 changed**, a group and a `concurrency`.
- 🔴 `kafka.listener.concurrency-not-an-integer`: `'three'` is not a number, so the service does not start.
- 🟠 `kafka.listener.non-unique-group-id`, on both listeners of `orders.messages.public` that now share the group
  `orders-public-router`: each gets only part of the messages.

## `test/add-shipment-notifications`

The library gets two publishes; fulfilment (Java) and orders (Kotlin) call them.

- API: **2 added**, SNS publish to `shipments-returned` and `shipments.delayed`.
- 🔴 `sns.topic.name-invalid`: Amazon SNS does not accept a dot in a topic name. The mistake is reported where the
  library publishes.

## Current limits

This repository holds several services, each with its own configuration. In 1.0.0-eap.1 a scan of the whole repository
does not keep them apart:

- **Configuration and shared class names:** a name that comes from `application.properties`, or from a constant in a
  class that every service has (`Destinations`), takes one service's value. Here 36 channel names of fulfilment and
  notifications show as the orders service's.
- **Calls:** classes of the same name in different services are not told apart, so some flows are reported that do not
  exist, such as the notifications SNS endpoint sending to the orders JMS queue.
- Names written as literals in the code are right.

Scanning one service at a time (`kurkikr -p services/fulfilment-java`) gets that service's names right, but leaves the
shared library out. So the workflow here scans the whole repository.

To be improved in a new release.
