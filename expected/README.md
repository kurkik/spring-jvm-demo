# Expected

What is correct for this code, written from the source.

- **Channels:** the APIs table in the [README](../README.md#apis-of-each-service), once for each service, with the
  names of [Names](../README.md#names).
- **Forwards:** within a service, the [forwards table](../README.md#forwards-in-each-service); between services, the
  [table](../README.md#between-services). `scripts/seed.sh` checks each at runtime.
- **Inspections:** [inspections.md](inspections.md).
- **Services stay apart:** a `${...}` placeholder resolves from the `application.properties` of the service that holds
  the code, and a call resolves to the class of that service (each has its own `MessagesRouter`, `FulfilmentService`
  and listeners).
- **Shared library:** a send through `ShipmentPublisher` belongs to the calling service, to the topic named by the
  constant in `SnsTopics`.
- **Resolved names:** every destination resolves to the literal name, whether written as a literal, a constant, a
  `${...}` placeholder, a `@Value` field or SpEL (`#{T(MultiMessagesListener).PUBLIC_MESSAGES}` is that service's
  `messages.public`).
- **STOMP:** a client sends to `/app` + the mapping. A handler without `@SendTo` that returns a value replies on
  `/topic` + the mapping. `@SendToUser("/queue/x")` is delivered at `/user/queue/x`.
