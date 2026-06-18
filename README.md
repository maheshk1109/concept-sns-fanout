# SNS Fanout Pattern

## What is SNS Fanout?

Publisher sends ONE message to SNS topic.
SNS delivers that message to ALL subscribers simultaneously.
This is called FAN-OUT — one message fans out to many consumers.

## Why SNS Fanout Instead of Direct SQS?

WITHOUT SNS:
- Publisher sends to queue-1, then queue-2, then queue-3
- Adding new consumer = change publisher code
- If publisher crashes after sending to queue-1 = queue-2 and queue-3 miss the message

WITH SNS Fanout:
- Publisher sends to ONE topic
- SNS delivers to ALL queues simultaneously
- Adding new consumer = add new subscription (publisher code never changes)

## Architecture

```
Spring Service (publishes once)
        │
        ▼
SNS Topic: order-events
        │
        ├──► SQS: notification-queue → sends email/SMS to customer
        │
        └──► SQS: analytics-queue → records for reporting
```

## Key Concepts Demonstrated

1. Create SNS topic
2. Create 2 SQS queues
3. Set SQS queue policies (allow SNS to send)
4. Subscribe both queues to the topic (RawMessageDelivery=true)
5. Publish ONE message to SNS
6. Verify BOTH queues received it simultaneously
7. SNS Filter Policy — notification-queue gets ORDER_CREATED only
8. Verify filter — analytics-queue gets all, notification-queue gets filtered
9. Cleanup

## How to Run

```bash
# Run the demo
mvn compile exec:java

# Run the tests
mvn test
```
