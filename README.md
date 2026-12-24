# A shop in Java and Kotlin, on seven messaging systems

Three Spring Boot services and a shared library that show what [Kurkik Review](https://license.pavelon.dev/) reads from
messaging code on the JVM: which channels each service receives from and sends to, how a message travels from one broker
and one service to the next, what a pull request changes, and what it breaks. The code is Java and Kotlin side by side,
and part of the publishing lives in a library the services share.

Java 25, Kotlin 2.3, Spring Boot 4.0, Gradle (Kotlin DSL).

Four independent Gradle projects and no root build. Each service pulls the library with `includeBuild`.

| Project | Language | Port |
|---|---|---|
| `shared/messaging-sns` | Java | library: SNS publisher, event types, topic names |
| `services/orders-kotlin` | Kotlin | 48091 |
| `services/fulfilment-java` | Java | 48092 |
| `services/notifications-mixed` | Java and Kotlin | 48093 |

## Run

Needs Docker (about 6 GB of memory for the stack), and `curl` and `python3` for the seed script.

```bash
docker compose up -d --build --wait
```

```bash
scripts/seed.sh
```

The seed publishes one message into every entry point of each service, then prints `ok` or `MISSING` for each of
148 forwards. It takes about five minutes and can be run again. `docker compose down` removes everything; nothing is
kept.

To build without Docker:

```bash
./gradlew -p services/orders-kotlin build
```

```bash
./gradlew -p services/fulfilment-java build
```

```bash
./gradlew -p services/notifications-mixed build
```

| Container | Host port | Profile |
|---|---|---|
| orders, fulfilment, notifications (STOMP at `/ws`, SNS endpoint) | 48091, 48092, 48093 | `all` |
| Apache Kafka 4.4 | 39092 | `kafka` |
| Apache Pulsar 4.0 (binary, admin) | 46650, 48080 | `pulsar` |
| LocalStack 4.9 (Amazon SNS and SQS) | 44566 | `sns`, `sqs` |
| Apache ActiveMQ Artemis (JMS; console) | 41616, 48161 | `jms` |
| RabbitMQ 4 (AMQP; management) | 45672, 45673 | `rabbitmq` |

To run a service outside Docker, start the brokers and use `./gradlew -p services/fulfilment-java bootRun`; the defaults in its
`application.properties` point at the host ports. Then seed with, for that service,
`FULFILMENT_ENDPOINT=http://host.docker.internal:48092 scripts/seed.sh`.

## Between services

```mermaid
flowchart LR
    O[orders]
    F[fulfilment]
    N[notifications]
    S[SNS shipments-events]
    O -- "Kafka orders.accepted" --> F
    O -- "RabbitMQ orders.payments.archived" --> N
    F -- "Pulsar fulfilment.shipments.archive" --> N
    O --> S
    F --> S
    N --> S
    S -- HTTP --> O
    S -- HTTP --> F
    S -- HTTP --> N
```

| From | To | Kind | Code |
|---|---|---|---|
| Kafka `orders.accepted` (orders) | SQS `fulfilment-orders-fulfilment` | cross-protocol | fulfilment `IntakeListener` |
| RabbitMQ `orders.payments.archived` (orders) | Kafka `notifications.messages.public` | cross-protocol | notifications `ArchivedPaymentsListener` |
| Pulsar `fulfilment.shipments.archive` (fulfilment) | STOMP `/topic/notifications/shipments` | cross-protocol | notifications `ArchivedShipmentsListener` |
| SNS `shipments-events` (any service) | every service's `/public/sns/<service>/shipments` | fan-out | `ShipmentPublisher` in the library, each `ShipmentNotificationsEndpoint` |

## Names

Every service has its own channels and groups, so a clean `main` has no conflicts between them. `<service>` below is
`orders`, `fulfilment` or `notifications`, and a name from the table is prefixed with it, unless it already starts
with it:

- Kafka, RabbitMQ, JMS, Pulsar: `<service>.<name>` (`fulfilment.messages.1`, `orders.payments.requests`).
- SQS queues and consumer groups: `<service>-<name>` (`fulfilment-orders-fulfilment`, `orders-group_1`). The group
  `orders` of the order listeners is `<service>-pipeline`.
- STOMP: `/app/<service>/<mapping>`, `/topic/<service>/<name>`, `/user/queue/<service>/<name>`.
- SNS: the topics `shipments-events`, `shipments-ordered.fifo` and `shipments-audit` are shared, constants in the
  library's `SnsTopics`.

The `dev` Spring profile renames a service's `orders.created` topic and `orders-fulfilment` queue with a `dev` prefix.

## Forwards in each service

A *forward* is a message that leaves because another one arrived. Names are written without the prefix.

| From | To | Kind | Code |
|---|---|---|---|
| RabbitMQ `payments.requests` | the request's `reply_to` | reply | `PaymentsListener.authorize` |
| RabbitMQ `payments.confirmed` | Kafka `orders.paid` | cross-protocol | `PaymentsListener.onPaymentConfirmed` |
| RabbitMQ `payments.audit` | RabbitMQ `payments.exchange` / `payments.archived` | direct | `PaymentsListener.archive` |
| Kafka `orders.created` | Kafka `orders.accepted` | call chain | `OrderEventsListener` → `OrderService` → `OrderEventsPublisher` |
| Kafka `orders.validate` | Kafka `orders.validate.results` | reply | `OrderEventsListener.validate` |
| Kafka `orders.paid` | SQS `orders-fulfilment` | cross-protocol | `OrderEventsListener.onOrderPaid` |
| SQS `orders-fulfilment` | SNS `shipments-events` | call chain, cross-protocol | `FulfilmentListener` → `FulfilmentService` → `ShipmentPublisher` |
| SQS `orders-returns` | SQS `orders-returns-archive` | direct | `FulfilmentListener.onReturn` |
| SNS endpoint `/public/sns/shipments` | JMS `shipping.dispatch` | cross-protocol | `ShipmentNotificationsEndpoint.onShipment` |
| JMS `shipping.dispatch` | Pulsar `shipments.tracking` | cross-protocol | `DispatchListener.dispatch` |
| JMS `shipping.quotes` | JMS `shipping.quotes.replies` | reply | `DispatchListener.quote` |
| JMS `shipping.audit` | JMS `shipping.audit.archive` | direct | `DispatchListener.audit` |
| Pulsar `shipments.tracking` | STOMP `/topic/shipments` | cross-protocol | `TrackingListener.track` |
| Pulsar `shipments.delivered` | Pulsar `shipments.archive` | direct | `TrackingListener.archive` |
| Pulsar `messages.public` | Kafka `topic-key-message-0` … `3` | call chain, cross-protocol | `PulsarMessagesListener.listenRequest` → `MessagesRouter` |
| Pulsar `someTopic` (reader) | Kafka `topic-key-message-0` … `3` | call chain, cross-protocol | `PulsarMessagesListener.listenString` → `MessagesRouter` |
| Kafka `messages.public` | Kafka `topic-key-message-0` … `3` | call chain | `PublicMessagesListener.listen` → `MessagesRouter` |
| Kafka `messages.public` | Kafka `messages.public.replies` | reply | `PublicMessagesListener.listenAndReply` |
| Kafka `methodLevel.messages.5` | Kafka `messages.public.replies` | reply | `MessagesListener.method_listenAndReply` |
| Kafka `messages.1` … `4`, `6` … `8`, pattern `messages.\d\d+`, `messages`, `messages-replies`, `messages.public` | Kafka `messages.replies` | reply | `MultiMessagesListener` (class-level) |
| Kafka `messages.replies`, `messages.replies-2`, `messages.replies-3` | Kafka `replies` | reply | `MultiMessagesListener2` (class-level) |
| STOMP `/app/shipments.status` | STOMP `/topic/shipments.status` | reply | `ShipmentsStompController.status` |
| STOMP `/app/shipments.redirect` | STOMP `/topic/shipments` | direct | `ShipmentsStompController.redirect` |
| STOMP `/app/messages` | STOMP `/topic/messages` | reply | `Mappings.broadcastMessage` |
| STOMP `/app/echo-messages` | STOMP `/topic/echo-messages` | reply (default destination) | `Mappings.handleEchoMessage` |
| STOMP `/app/private-messages` | STOMP `/user/queue/private-messages` | reply to the sender | `Mappings.forwardMessage` |
| STOMP subscribe `/app/notifications-3` | STOMP `/topic/notifications-3` | reply | `Mappings.onSubscribeWithSendToWithReturn` |

## APIs of each service

| Protocol | Receives | Sends |
|---|---|---|
| Apache Kafka | `messages.public`, `messages.1` … `4`, `messages.6` … `8`, `messages.\d\d+`, `messages`, `messages-replies`, `messages.replies`, `messages.replies-2`, `messages.replies-3`, `methodLevel.messages.1` … `6`, `topic.name`, `orders.created`, `orders.paid`, `orders.validate` | `topic-key-message-0` … `3`, `messages.public.replies`, `messages.replies`, `replies`, `orders.accepted`, `orders.validate.results`, `orders.paid` |
| RabbitMQ | `payments.requests`, `payments.confirmed`, `payments.audit` | `payments.exchange` / `payments.archived`, `payments.requests`, `reply_to` |
| JMS | `shipping.dispatch`, `shipping.quotes`, `shipping.audit` | `shipping.dispatch`, `shipping.quotes.replies`, `shipping.audit.archive` |
| Apache Pulsar | `messages.public`, `someTopic`, `shipments.tracking`, `shipments.delivered` | `shipments.tracking`, `shipments.archive` |
| Amazon SQS | `orders-fulfilment`, `orders-returns` | `orders-fulfilment`, `orders-returns-archive` |
| Amazon SNS | `/public/sns/shipments` (HTTP) | `shipments-events`, `shipments-ordered.fifo`, `shipments-audit` |
| STOMP | `/app/messages`, `/app/echo-messages`, `/app/private-messages`, `/app/shipments.status`, `/app/shipments.redirect`, `/app/demo1/send`, `/app/notifications-1`, `/app/notifications-3` | `/topic/messages`, `/topic/echo-messages`, `/topic/shipments`, `/topic/shipments.status`, `/topic/notifications-3`, `/topic/events`, `/user/queue/private-messages`, `/user/queue/notifications` |

Some senders have no caller, so nothing is ever sent through them: `MessagesRouter.broadcast_int`,
`PaymentsClient.authorize`, `ShipmentPublisher.shipmentOrdered` and `shipmentAudited`, `Mappings.sendMessage`.

## Five pull requests

`main` has no findings. Each `test/*` branch is one change somebody could send as a pull request, and each reaches
across projects: Java, Kotlin or the shared library. [FINDINGS.md](FINDINGS.md) has the report for each, and the
[current limits](FINDINGS.md#current-limits) for a repository with several services.

| Branch | The change | What Kurkik Review says |
|---|---|---|
| `test/add-sqs-order-cancellations` | orders (Kotlin) sends cancellations to a queue fulfilment (Java) reads | a queue added, with its sender and listener |
| `test/update-sns-audit-topic` | the library's audit topic is renamed, and two services start using it | the channel change, followed from the library into the services |
| `test/remove-order-paid-listener` | the `orders.paid` listener is deleted in Java and Kotlin | listeners and sends removed: paid orders are no longer queued for shipping |
| `test/add-kafka-listener-with-problems` | a new listener in Java, a group copied in Kotlin, a bad setting in Java | one listener added, a warning on two listeners, one error |
| `test/add-shipment-notifications` | the library gets two new publishes | two topics added, one of them with a name Amazon SNS rejects |

## Read it with Kurkik Review

Kurkik Review (`kurkikr`) reads the source; nothing has to run or be built. It needs a license key:
[buy one or start the 14-day trial](https://buy.polar.sh/polar_cl_3Vb9TpnUbpRkl22SIQ18TrdDJP5ovgSgxy2RR0HNnWr).

```bash
kurkikr license set KURKIK-REVIEW-…
```

```bash
kurkikr
```

That writes the APIs, the topology and the findings to `.kurkik-review/`. To see what a branch changes:

```bash
git switch test/add-shipment-notifications
```

```bash
kurkikr diff --base main
```

In this repository on GitHub, `.github/workflows/kurkik-review.yml` posts the same report on every pull request. It needs
the license key in the repository secret `KURKIK_REVIEW_LICENSE_KEY`, and sends the findings to code scanning.

What is correct for the code is written down in [`expected/`](expected).

## License

[MIT](LICENSE) for this demo. Kurkik Review itself is proprietary and has its own license.
