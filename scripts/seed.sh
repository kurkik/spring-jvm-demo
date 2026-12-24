#!/usr/bin/env bash
# Publishes one message into every entry point of the three services and waits for each forward in the README to
# show up, the ones between services included. Needs the stack running (docker compose up -d --wait), plus curl
# and python3 on this machine.
set -euo pipefail
cd "$(dirname "$0")/.."

RUN=$(date +%s)
WAIT=${WAIT:-180}
OUT=$(mktemp -d)
RABBIT=http://localhost:45673/api
PULSAR=http://localhost:48080/admin/v2/persistent/public/default
ARN=arn:aws:sns:eu-west-1:000000000000
SERVICES="orders fulfilment notifications"
touch "$OUT"/{kafka,sqs,pulsar,jms,rabbit,stomp}

port()     { case $1 in orders) echo 48091 ;; fulfilment) echo 48092 ;; notifications) echo 48093 ;; esac; }
# A service's name for a destination: prefixed with the service, unless it starts with it already.
of()       { case $2 in "$1".*) echo "$2" ;; *) echo "$1.$2" ;; esac; }
ofq()      { case $2 in "$1"-*) echo "$2" ;; *) echo "$1-$2" ;; esac; }
re()       { echo "${1//./\\.}"; }
dc()       { docker compose exec -T "$@"; }
awsl()     { dc localstack awslocal "$@"; }
queue()    { echo "http://sqs.eu-west-1.localhost.localstack.cloud:4566/000000000000/$1"; }
kafka()    { dc -e KAFKA_HEAP_OPTS=-Xmx64m kafka /opt/kafka/bin/"$@"; }
# Kafka's command-line tools take seconds to start: run a few at a time.
throttle() { while [ "$(jobs -rp | grep -vx "${WATCHERS:-}" | wc -l)" -ge 6 ]; do sleep 0.3; done; }
produce()  { # service topic value
  printf '__TypeId__:com.github.pakisan.%s.messages.api.v1.dto.SendPublicMessageRequest\t%s\n' "$1" "$3" |
    kafka kafka-console-producer.sh --bootstrap-server localhost:9092 --topic "$2" \
      --reader-property parse.headers=true >/dev/null
}
order_record() { # service topic value
  printf '__TypeId__:com.github.pakisan.%s.pipeline.dto.OrderEvent\t%s\n' "$1" "$3" |
    kafka kafka-console-producer.sh --bootstrap-server localhost:9092 --topic "$2" \
      --reader-property parse.headers=true >/dev/null
}
rabbit()   { curl -sf -u guest:guest -H 'content-type: application/json' "$@"; }
amqp()     { # queue payload [reply-to]
  local props='"content_type":"application/json","priority":0'
  if [ -n "${3:-}" ]; then props="$props,\"reply_to\":\"$3\""; fi
  rabbit -X POST "$RABBIT/exchanges/%2F/amq.default/publish" \
    -d "{\"properties\":{$props},\"routing_key\":\"$1\",\"payload\":\"${2//\"/\\\"}\",\"payload_encoding\":\"string\"}" >/dev/null
}
artemis()  { dc artemis /var/lib/artemis-instance/bin/artemis "$@" --user demo --password demo; }
jms()      { # queue payload type-class [extra-property-json]
  artemis producer --silent --destination "queue://$1" --message-count 1 --message "$2" \
    --properties "[{\"type\":\"string\",\"key\":\"_type\",\"value\":\"$3\"}${4:+,$4}]" >/dev/null
}
pulsar()   { dc pulsar bin/pulsar-client produce "$1" -m "$2" -s '\n' >/dev/null 2>&1; }
order()    { echo "{\"orderId\":\"$1\",\"customer\":\"Ada\",\"amount\":42.0}"; }
ship()     { echo "{\"orderId\":\"$1\",\"address\":\"1 Demo Street\"}"; }
message()  { echo "{\"message\":\"$1\"}"; }

echo "Run $RUN: preparing observers"
# Observers: a queue subscribed to the shared SNS topic, and Pulsar subscriptions that keep what is published.
awsl sqs create-queue --queue-name observe-shipments-events >/dev/null
awsl sns create-topic --name shipments-events >/dev/null
awsl sns subscribe --topic-arn $ARN:shipments-events --protocol sqs --attributes RawMessageDelivery=true \
  --notification-endpoint arn:aws:sqs:eu-west-1:000000000000:observe-shipments-events >/dev/null
pending() {
  awsl sns get-subscription-attributes --subscription-arn "$1" --query Attributes.PendingConfirmation --output text
}
# Each service's own HTTP endpoint; it confirms the subscription itself.
subscribe() { # service
  local base
  case $1 in
    orders) base=${ORDERS_ENDPOINT:-http://orders:48091} ;;
    fulfilment) base=${FULFILMENT_ENDPOINT:-http://fulfilment:48092} ;;
    notifications) base=${NOTIFICATIONS_ENDPOINT:-http://notifications:48093} ;;
  esac
  awsl sns subscribe --topic-arn $ARN:shipments-events --protocol http --return-subscription-arn \
    --notification-endpoint "$base/public/sns/$1/shipments" --query SubscriptionArn --output text | tr -d '\r'
}
for s in $SERVICES; do
  awsl sqs create-queue --queue-name "$(ofq $s orders-returns-archive)" >/dev/null
  subscription=$(subscribe $s)
  # A subscription left unconfirmed gets no second confirmation request: start it again.
  if [ "$(pending "$subscription")" != false ]; then
    awsl sns unsubscribe --subscription-arn "$subscription"
    subscription=$(subscribe $s)
  fi
  for i in $(seq 30); do
    [ "$(pending "$subscription")" = false ] && break
    sleep 1
    if [ "$i" = 30 ]; then echo "The $s service did not confirm the SNS subscription" >&2; exit 1; fi
  done
  for topic in shipments.tracking shipments.archive; do
    dc pulsar bin/pulsar-admin topics create-subscription -s "seed-$RUN" -m earliest \
      "persistent://public/default/$s.$topic" >/dev/null
  done
  rabbit -X PUT "$RABBIT/queues/%2F/seed.$s.replies" -d '{"durable":true,"auto_delete":false}' >/dev/null
done

WATCHERS=
for s in $SERVICES; do
  python3 scripts/stomp.py $s "$(port $s)" "$s-$RUN" $((WAIT + 300)) >>"$OUT/stomp" &
  WATCHERS="$WATCHERS${WATCHERS:+
}$!"
done
cleanup() {
  kill $WATCHERS 2>/dev/null || true
  for s in $SERVICES; do
    for topic in shipments.tracking shipments.archive; do
      dc pulsar bin/pulsar-admin topics unsubscribe -f -s "seed-$RUN" \
        "persistent://public/default/$s.$topic" >/dev/null 2>&1 || true
    done
  done
  rm -rf "$OUT"
}
trap cleanup EXIT
for _ in $(seq 40); do [ "$(grep -c '^ready' "$OUT/stomp" || true)" = 3 ] && break; sleep 0.5; done

# One shipment on the shared SNS topic: all three services receive it.
# A service reads the notification as JSON only when the contentType attribute says so (SnsTemplate sets it).
awsl sns publish --topic-arn $ARN:shipments-events --subject "Shipment created" --message "$(ship "sns-$RUN")" \
  --message-attributes '{"contentType":{"DataType":"String","StringValue":"application/json"}}' >/dev/null

for s in $SERVICES; do
  echo "Publishing into the $s service"
  t="$s-$RUN"
  amqp "$(of $s payments.requests)" "$(order "request-$t")" "seed.$s.replies"
  amqp "$(of $s payments.confirmed)" "$(order "confirmed-$t")"
  amqp "$(of $s payments.audit)" "$(order "audit-$t")"
  awsl sqs send-message --queue-url "$(queue "$(ofq $s orders-fulfilment)")" --message-body "$(order "fulfil-$t")" >/dev/null
  awsl sqs send-message --queue-url "$(queue "$(ofq $s orders-returns)")" --message-body "$(order "return-$t")" >/dev/null
  jms "$(of $s shipping.quotes)" "$(order "quote-$t")" "com.github.pakisan.$s.pipeline.dto.OrderEvent"
  jms "$(of $s shipping.audit)" "$(ship "jmsaudit-$t")" com.github.pakisan.messaging.sns.ShipmentEvent \
    '{"type":"string","key":"priority","value":"high"}'
  pulsar "$(of $s shipments.delivered)" "$(ship "delivered-$t")"
  pulsar "$(of $s messages.public)" "$(message "pulsar-$t")"
  pulsar "$(of $s someTopic)" "$(message "reader-$t")"
  for name in created validate paid; do
    throttle
    order_record $s "$(of $s orders.$name)" "$(order "$name-$t")" &
  done
  throttle; produce $s "$(of $s messages.public)" "$(message "public-$t")" &
  throttle; produce $s "$(of $s methodLevel.messages.5)" "$(message "method5-$t")" &
  throttle; produce $s "$(of $s messages.1)" "$(message "class-$t")" &
  # The other subscriptions of the class-level listener, and of the one that answers it.
  for name in messages.2 messages.3 messages.4 messages.6 messages.7 messages.8 messages.10 messages \
    messages-replies messages.replies-2 messages.replies-3; do
    throttle
    produce $s "$(of $s $name)" "$(message "from-$name-$t")" &
  done
done
# wait for the publishers, not for the watchers
throttle_all() { while [ -n "$(jobs -rp | grep -vx "$WATCHERS" || true)" ]; do sleep 0.3; done; }
throttle_all

# Each observer collects what has arrived so far into its own file.
collect() {
  # One consumer a topic, so that each record is known by the topic it was read from.
  local s name topic q i body
  for s in $SERVICES; do
    for name in orders.paid orders.accepted orders.validate.results topic-key-message-{0,1,2,3} \
      messages.public.replies messages.replies replies; do
      topic=$(of $s $name)
      throttle
      kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic "$topic" --from-beginning \
        --timeout-ms 3000 2>/dev/null </dev/null | sed "s/^/$topic /" >"$OUT/kafka-$topic" &
    done
  done
  throttle_all
  cat "$OUT"/kafka-* >"$OUT/kafka"

  for q in observe-shipments-events $(for s in $SERVICES; do ofq $s orders-returns-archive; done); do
    # Take what was read off the queue, so the next round sees the rest.
    while body=$(awsl sqs receive-message --queue-url "$(queue $q)" --max-number-of-messages 10 \
      --wait-time-seconds 1 --query 'Messages[].[ReceiptHandle,Body]' --output text 2>/dev/null) &&
      [ -n "$body" ] && [ "${body%%[[:space:]]*}" != None ]; do
      echo "$body" | while IFS=$'\t' read -r handle text; do
        echo "$q $text" >>"$OUT/sqs"
        awsl sqs delete-message --queue-url "$(queue $q)" --receipt-handle "$handle" </dev/null
      done
    done
  done

  # Peeking through the admin API: it leaves the messages there and needs no consumer.
  : >"$OUT/pulsar"
  for s in $SERVICES; do
    for name in shipments.tracking shipments.archive; do
      for i in $(seq 100); do
        body=$(curl -sf "$PULSAR/$s.$name/subscription/seed-$RUN/position/$i" | tr '\n\0' '  ') || break
        echo "$s.$name $body" >>"$OUT/pulsar"
      done
    done
  done

  for s in $SERVICES; do
    for name in shipping.quotes.replies shipping.audit.archive; do
      q=$(of $s $name)
      artemis browser --verbose --destination "queue://$q" 2>/dev/null </dev/null | sed "s/^/$q /" >>"$OUT/jms" || true
    done
    # orders.payments.archived belongs to the notifications service, which consumes it
    for q in $([ $s = orders ] || of $s payments.archived) "seed.$s.replies"; do
      body=$(rabbit -X POST "$RABBIT/queues/%2F/$q/get" \
        -d '{"count":100,"ackmode":"ack_requeue_false","encoding":"auto"}') || continue
      echo "$q $body" >>"$OUT/rabbit"
    done
  done
}

# forward | observer file | pattern
CHECKS=
check() { CHECKS+="$1|$2|$3"$'\n'; }
for s in $SERVICES; do
  t="$s-$RUN"
  confirmed=$(of $s orders.paid)
  accepted=$(of $s orders.accepted)
  results=$(of $s orders.validate.results)
  replies=$(re "$(of $s messages.public.replies)")
  class=$(re "$(of $s messages.replies)")
  last=$(re "$(of $s replies)")
  tracking=$(re "$s.shipments.tracking")
  p="[$s]"
  check "$p RabbitMQ payments.requests -> reply_to" rabbit "seed.$s.replies .*request-$t"
  check "$p RabbitMQ payments.confirmed -> Kafka orders.paid" kafka "^$(re $confirmed) .*confirmed-$t"
  [ $s = orders ] ||
    check "$p RabbitMQ payments.audit -> payments.exchange / payments.archived" rabbit "$(of $s payments.archived) .*audit-$t"
  check "$p Kafka orders.created -> Kafka orders.accepted" kafka "^$(re $accepted) .*created-$t"
  check "$p Kafka orders.validate -> Kafka orders.validate.results" kafka "^$(re $results) .*validate-$t"
  check "$p Kafka orders.paid -> SQS orders-fulfilment (seen downstream in SNS)" sqs "observe-shipments-events .*paid-$t"
  check "$p SQS orders-fulfilment -> SNS shipments-events" sqs "observe-shipments-events .*fulfil-$t"
  check "$p SQS orders-returns -> SQS orders-returns-archive" sqs "$(ofq $s orders-returns-archive) .*return-$t"
  check "$p SNS endpoint -> JMS shipping.dispatch -> Pulsar shipments.tracking" pulsar "^$tracking .*sns-$RUN"
  check "$p JMS shipping.quotes -> shipping.quotes.replies" jms "$(of $s shipping.quotes.replies) .*quote-$t"
  check "$p JMS shipping.audit -> shipping.audit.archive" jms "$(of $s shipping.audit.archive) .*jmsaudit-$t"
  check "$p Pulsar shipments.tracking -> STOMP /topic/shipments" stomp "^/topic/$s/shipments .*sns-$RUN"
  check "$p Pulsar shipments.delivered -> Pulsar shipments.archive" pulsar "^$s\.shipments\.archive .*delivered-$t"
  check "$p Whole pipeline: RabbitMQ payments.confirmed -> STOMP /topic/shipments" stomp "^/topic/$s/shipments .*confirmed-$t"
  check "$p STOMP shipments.status -> /topic/shipments.status" stomp "^/topic/$s/shipments\.status .*stomp-status-$t"
  check "$p STOMP shipments.redirect -> /topic/shipments" stomp "^/topic/$s/shipments .*stomp-redirect-$t"
  check "$p STOMP messages -> /topic/messages" stomp "^/topic/$s/messages stomp-messages-$t"
  check "$p STOMP echo-messages -> /topic/echo-messages" stomp "^/topic/$s/echo-messages stomp-echo-messages-$t"
  check "$p STOMP private-messages -> /user/queue/private-messages" stomp "private-messages.* stomp-private-messages-$t"
  check "$p STOMP notifications-3 -> /topic/notifications-3" stomp "^/topic/$s/notifications-3 .*Notification Title"
  for i in 0 1 2 3; do
    key=$(re "$(of $s topic-key-message-$i)")
    check "$p Kafka messages.public -> Kafka topic-key-message-$i" kafka "^$key .*public-$t"
    check "$p Pulsar messages.public -> Kafka topic-key-message-$i" kafka "^$key .*pulsar-$t"
    check "$p Pulsar someTopic -> Kafka topic-key-message-$i" kafka "^$key .*reader-$t"
  done
  check "$p Kafka messages.public -> Kafka messages.public.replies" kafka "^$replies .*public-$t (replied)"
  check "$p Kafka methodLevel.messages.5 -> Kafka messages.public.replies" kafka "^$replies .*method5-$t"
  check "$p Kafka messages.public (SpEL topic) -> Kafka messages.replies" kafka "^$class .*public-$t"
  check "$p Kafka messages.1 -> Kafka messages.replies" kafka "^$class .*class-$t"
  check "$p Kafka messages.replies -> Kafka replies" kafka "^$last .*class-$t"
  for name in messages.2 messages.3 messages.4 messages.6 messages.7 messages.8 messages.10 messages messages-replies; do
    check "$p Kafka $name -> Kafka messages.replies" kafka "^$class .*from-$name-$t"
  done
  for name in messages.replies-2 messages.replies-3; do
    check "$p Kafka $name -> Kafka replies" kafka "^$last .*from-$name-$t"
  done
done
# Between services
check "[orders -> fulfilment] Kafka orders.accepted -> SQS -> SNS shipments-events" sqs "observe-shipments-events .*created-orders-$RUN"
check "[orders -> notifications] RabbitMQ orders.payments.archived -> Kafka messages.public" kafka \
  "^notifications\.messages\.public\.replies .*audit-orders-$RUN (replied)"
check "[fulfilment -> notifications] Pulsar fulfilment.shipments.archive -> STOMP" stomp \
  "^/topic/notifications/shipments .*delivered-fulfilment-$RUN"
check "[orders -> everyone] SNS shipments-events -> STOMP of fulfilment" stomp "^/topic/fulfilment/shipments .*fulfil-orders-$RUN"
check "[orders -> everyone] SNS shipments-events -> STOMP of notifications" stomp "^/topic/notifications/shipments .*fulfil-orders-$RUN"

echo "Waiting for the forwards (up to ${WAIT}s)"
deadline=$((SECONDS + WAIT))
while :; do
  collect
  missing=$(echo "$CHECKS" | while IFS='|' read -r name file pattern; do
    [ -z "$name" ] || grep -a -q -- "$pattern" "$OUT/$file" || echo "$name"
  done)
  { [ -z "$missing" ] || [ $SECONDS -ge $deadline ]; } && break
  echo "  still waiting for $(echo "$missing" | grep -c .)"
done

echo
echo "$CHECKS" | while IFS='|' read -r name file pattern; do
  [ -z "$name" ] && continue
  if grep -a -q -- "$pattern" "$OUT/$file"; then echo "  ok       $name"; else echo "  MISSING  $name"; fi
done
echo "$(echo "$CHECKS" | grep -c .) checks, $(echo "$missing" | grep -c . || true) missing"
[ -z "$missing" ]
