package com.lastmile;

import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sns.model.*;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.*;

import java.util.List;
import java.util.Map;

/**
 * ============================================================
 * CONCEPT: SNS Fanout + Filter Policy
 * ============================================================
 *
 * HOW TO RUN:
 *   mvn compile exec:java
 *
 * WHAT THIS DEMO DOES:
 *   PART 1 — FANOUT:
 *     1. Create SNS topic
 *     2. Create notification-queue + analytics-queue
 *     3. Set SQS policies (allow SNS to send)
 *     4. Subscribe both queues (RawMessageDelivery=true)
 *     5. Publish ORDER_CREATED to SNS once
 *     6. Verify BOTH queues received it ✅
 *
 *   PART 2 — FILTER POLICY:
 *     7. Add filter policy on notification-queue (ORDER_CREATED only)
 *     8. Publish ORDER_CREATED → both queues receive ✅
 *     9. Publish ORDER_DELIVERED → only analytics-queue receives ✅
 *        notification-queue gets NOTHING (filtered out)
 *
 *  10. Cleanup
 */
public class SnsFanoutDemo {

    static final String REGION            = "ap-southeast-2";
    static final String TOPIC             = "concept-order-events";
    static final String NOTIFICATION_Q    = "concept-notification-queue";
    static final String ANALYTICS_Q       = "concept-analytics-queue";

    static SnsClient sns;
    static SqsClient sqs;
    static String topicArn;
    static String notifQueueUrl;
    static String analyticsQueueUrl;
    static String notifSubArn;
    static String analyticsSubArn;

    public static void main(String[] args) throws InterruptedException {

        sns = SnsClient.builder().region(Region.of(REGION))
                .credentialsProvider(DefaultCredentialsProvider.create()).build();
        sqs = SqsClient.builder().region(Region.of(REGION))
                .credentialsProvider(DefaultCredentialsProvider.create()).build();

        System.out.println("========================================");
        System.out.println(" SNS Fanout + Filter Policy Demo");
        System.out.println("========================================\n");

        // ── STEP 1: Create SNS Topic ──────────────────────────────────────────
        topicArn = sns.createTopic(r -> r.name(TOPIC)).topicArn();
        System.out.println("✅ STEP 1: SNS topic created — " + topicArn);

        // ── STEP 2: Create SQS Queues ─────────────────────────────────────────
        notifQueueUrl     = createQueue(NOTIFICATION_Q);
        analyticsQueueUrl = createQueue(ANALYTICS_Q);
        System.out.println("✅ STEP 2: Created queues — " + NOTIFICATION_Q + " + " + ANALYTICS_Q);

        // ── STEP 3: Set Queue Policies (allow SNS to send) ────────────────────
        String notifArn     = getQueueArn(notifQueueUrl);
        String analyticsArn = getQueueArn(analyticsQueueUrl);
        setQueuePolicy(notifQueueUrl, notifArn);
        setQueuePolicy(analyticsQueueUrl, analyticsArn);
        System.out.println("✅ STEP 3: Queue policies set — SNS allowed to send");

        // ── STEP 4: Subscribe both queues to SNS topic ────────────────────────
        // RawMessageDelivery=true — SQS receives your raw JSON (no SNS envelope)
        notifSubArn = sns.subscribe(SubscribeRequest.builder()
                .topicArn(topicArn)
                .protocol("sqs")
                .endpoint(notifArn)
                .attributes(Map.of("RawMessageDelivery", "true"))
                .build()).subscriptionArn();

        analyticsSubArn = sns.subscribe(SubscribeRequest.builder()
                .topicArn(topicArn)
                .protocol("sqs")
                .endpoint(analyticsArn)
                .attributes(Map.of("RawMessageDelivery", "true"))
                .build()).subscriptionArn();
        System.out.println("✅ STEP 4: Both queues subscribed to SNS topic");

        // ── STEP 5: Publish ONE message — fanout to BOTH queues ───────────────
        System.out.println("\n--- PART 1: FANOUT ---");
        publish("ORDER_CREATED", "{\"orderId\":\"ORD-001\",\"customerId\":\"CUST-001\",\"eventType\":\"ORDER_CREATED\"}");
        System.out.println("✅ STEP 5: Published ORDER_CREATED to SNS once");

        Thread.sleep(2000);

        // ── STEP 6: Verify BOTH queues received ──────────────────────────────
        System.out.println("\nSTEP 6: Checking both queues...");
        String notifMsg     = receiveAndDelete(notifQueueUrl);
        String analyticsMsg = receiveAndDelete(analyticsQueueUrl);

        System.out.println("  notification-queue received: " + (notifMsg != null ? "✅ YES — " + notifMsg : "❌ NO"));
        System.out.println("  analytics-queue    received: " + (analyticsMsg != null ? "✅ YES — " + analyticsMsg : "❌ NO"));

        // ── STEP 7: Add Filter Policy on notification-queue ───────────────────
        System.out.println("\n--- PART 2: FILTER POLICY ---");
        // notification-queue ONLY receives messages where eventType = ORDER_CREATED
        sns.setSubscriptionAttributes(SetSubscriptionAttributesRequest.builder()
                .subscriptionArn(notifSubArn)
                .attributeName("FilterPolicy")
                .attributeValue("{\"eventType\":[\"ORDER_CREATED\"]}")
                .build());
        System.out.println("✅ STEP 7: Filter policy set on notification-queue — ORDER_CREATED only");

        Thread.sleep(2000); // wait for filter policy to propagate

        // ── STEP 8: Publish ORDER_CREATED — both should receive ───────────────
        publish("ORDER_CREATED", "{\"orderId\":\"ORD-002\",\"eventType\":\"ORDER_CREATED\"}");
        Thread.sleep(2000);

        String notifMsg2     = receiveAndDelete(notifQueueUrl);
        String analyticsMsg2 = receiveAndDelete(analyticsQueueUrl);

        System.out.println("\nSTEP 8: Published ORDER_CREATED:");
        System.out.println("  notification-queue: " + (notifMsg2 != null ? "✅ received (filter matched)" : "❌ not received"));
        System.out.println("  analytics-queue:    " + (analyticsMsg2 != null ? "✅ received (no filter)" : "❌ not received"));

        // ── STEP 9: Publish ORDER_DELIVERED — only analytics should receive ───
        publish("ORDER_DELIVERED", "{\"orderId\":\"ORD-002\",\"eventType\":\"ORDER_DELIVERED\"}");
        Thread.sleep(2000);

        String notifMsg3     = receiveAndDelete(notifQueueUrl);
        String analyticsMsg3 = receiveAndDelete(analyticsQueueUrl);

        System.out.println("\nSTEP 9: Published ORDER_DELIVERED:");
        System.out.println("  notification-queue: " + (notifMsg3 != null ? "❌ received (should be filtered!)" : "✅ NOT received (filter worked!)"));
        System.out.println("  analytics-queue:    " + (analyticsMsg3 != null ? "✅ received (no filter)" : "❌ not received"));

        // ── STEP 10: Cleanup ──────────────────────────────────────────────────
        System.out.println("\nSTEP 10: Cleanup...");
        sns.deleteTopic(r -> r.topicArn(topicArn));
        sqs.deleteQueue(r -> r.queueUrl(notifQueueUrl));
        sqs.deleteQueue(r -> r.queueUrl(analyticsQueueUrl));
        System.out.println("✅ Cleaned up topic + queues");

        System.out.println("\n========================================");
        System.out.println(" Demo Complete!");
        System.out.println("========================================");
    }

    static void publish(String eventType, String payload) {
        sns.publish(PublishRequest.builder()
                .topicArn(topicArn)
                .message(payload)
                .messageAttributes(Map.of(
                        "eventType", MessageAttributeValue.builder()
                                .dataType("String")
                                .stringValue(eventType)
                                .build()))
                .build());
    }

    static String createQueue(String name) {
        try {
            return sqs.getQueueUrl(r -> r.queueName(name)).queueUrl();
        } catch (QueueDoesNotExistException e) {
            return sqs.createQueue(r -> r.queueName(name)).queueUrl();
        }
    }

    static String getQueueArn(String queueUrl) {
        return sqs.getQueueAttributes(GetQueueAttributesRequest.builder()
                .queueUrl(queueUrl)
                .attributeNames(QueueAttributeName.QUEUE_ARN)
                .build()).attributes().get(QueueAttributeName.QUEUE_ARN);
    }

    static void setQueuePolicy(String queueUrl, String queueArn) {
        String policy = String.format(
                "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\"," +
                "\"Principal\":{\"Service\":\"sns.amazonaws.com\"}," +
                "\"Action\":\"sqs:SendMessage\",\"Resource\":\"%s\"," +
                "\"Condition\":{\"ArnEquals\":{\"aws:SourceArn\":\"%s\"}}}]}",
                queueArn, topicArn);
        sqs.setQueueAttributes(SetQueueAttributesRequest.builder()
                .queueUrl(queueUrl)
                .attributes(Map.of(QueueAttributeName.POLICY, policy))
                .build());
    }

    static String receiveAndDelete(String queueUrl) {
        ReceiveMessageResponse response = sqs.receiveMessage(r -> r
                .queueUrl(queueUrl)
                .maxNumberOfMessages(1)
                .waitTimeSeconds(3));
        if (response.messages().isEmpty()) return null;
        Message msg = response.messages().get(0);
        sqs.deleteMessage(r -> r.queueUrl(queueUrl).receiptHandle(msg.receiptHandle()));
        return msg.body();
    }
}
