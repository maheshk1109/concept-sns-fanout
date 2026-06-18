package com.lastmile;

import org.junit.jupiter.api.*;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sns.model.*;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.*;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for SNS Fanout + Filter Policy.
 * Run: mvn test
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class SnsFanoutDemoTest {

    static SnsClient sns;
    static SqsClient sqs;
    static String topicArn;
    static String queue1Url, queue2Url;
    static String queue1Arn, queue2Arn;
    static String sub1Arn, sub2Arn;

    @BeforeAll
    static void setup() {
        sns = SnsClient.builder().region(Region.of("ap-southeast-2"))
                .credentialsProvider(DefaultCredentialsProvider.create()).build();
        sqs = SqsClient.builder().region(Region.of("ap-southeast-2"))
                .credentialsProvider(DefaultCredentialsProvider.create()).build();

        topicArn  = sns.createTopic(r -> r.name("test-fanout-topic")).topicArn();
        queue1Url = createQueue("test-fanout-q1");
        queue2Url = createQueue("test-fanout-q2");
        queue1Arn = getArn(queue1Url);
        queue2Arn = getArn(queue2Url);

        setPolicy(queue1Url, queue1Arn);
        setPolicy(queue2Url, queue2Arn);

        sub1Arn = sns.subscribe(SubscribeRequest.builder()
                .topicArn(topicArn).protocol("sqs").endpoint(queue1Arn)
                .attributes(Map.of("RawMessageDelivery", "true"))
                .build()).subscriptionArn();

        sub2Arn = sns.subscribe(SubscribeRequest.builder()
                .topicArn(topicArn).protocol("sqs").endpoint(queue2Arn)
                .attributes(Map.of("RawMessageDelivery", "true"))
                .build()).subscriptionArn();
    }

    @Test
    @Order(1)
    void fanout_bothQueuesReceiveMessage() throws InterruptedException {
        sns.publish(r -> r.topicArn(topicArn).message("test-fanout-message"));
        Thread.sleep(2000);

        String msg1 = receive(queue1Url);
        String msg2 = receive(queue2Url);

        assertNotNull(msg1, "queue1 should receive message");
        assertNotNull(msg2, "queue2 should receive message");
        assertEquals("test-fanout-message", msg1);
        assertEquals("test-fanout-message", msg2);
        System.out.println("✅ fanout_bothQueuesReceiveMessage passed");
    }

    @Test
    @Order(2)
    void filterPolicy_queue1GetsFiltered() throws InterruptedException {
        sns.setSubscriptionAttributes(SetSubscriptionAttributesRequest.builder()
                .subscriptionArn(sub1Arn)
                .attributeName("FilterPolicy")
                .attributeValue("{\"eventType\":[\"ORDER_CREATED\"]}")
                .build());

        Thread.sleep(2000);

        sns.publish(PublishRequest.builder()
                .topicArn(topicArn)
                .message("{\"eventType\":\"ORDER_DELIVERED\"}")
                .messageAttributes(Map.of("eventType", MessageAttributeValue.builder()
                        .dataType("String").stringValue("ORDER_DELIVERED").build()))
                .build());
        Thread.sleep(2000);

        String msg1 = receive(queue1Url);
        String msg2 = receive(queue2Url);

        assertNull(msg1,    "queue1 should NOT receive ORDER_DELIVERED (filtered)");
        assertNotNull(msg2, "queue2 should receive ORDER_DELIVERED (no filter)");
        System.out.println("✅ filterPolicy_queue1GetsFiltered passed");
    }

    @Test
    @Order(3)
    void filterPolicy_queue1GetsOrderCreated() throws InterruptedException {
        sns.publish(PublishRequest.builder()
                .topicArn(topicArn)
                .message("{\"eventType\":\"ORDER_CREATED\"}")
                .messageAttributes(Map.of("eventType", MessageAttributeValue.builder()
                        .dataType("String").stringValue("ORDER_CREATED").build()))
                .build());
        Thread.sleep(2000);

        String msg1 = receive(queue1Url);
        String msg2 = receive(queue2Url);

        assertNotNull(msg1, "queue1 should receive ORDER_CREATED (filter matched)");
        assertNotNull(msg2, "queue2 should receive ORDER_CREATED (no filter)");
        System.out.println("✅ filterPolicy_queue1GetsOrderCreated passed");
    }

    @AfterAll
    static void cleanup() {
        try { sns.deleteTopic(r -> r.topicArn(topicArn)); } catch (Exception e) {}
        try { sqs.deleteQueue(r -> r.queueUrl(queue1Url)); } catch (Exception e) {}
        try { sqs.deleteQueue(r -> r.queueUrl(queue2Url)); } catch (Exception e) {}
        System.out.println("✅ Cleanup done");
    }

    static String createQueue(String name) {
        try { return sqs.getQueueUrl(r -> r.queueName(name)).queueUrl(); }
        catch (QueueDoesNotExistException e) {
            return sqs.createQueue(r -> r.queueName(name)).queueUrl();
        }
    }

    static String getArn(String url) {
        return sqs.getQueueAttributes(GetQueueAttributesRequest.builder()
                .queueUrl(url).attributeNames(QueueAttributeName.QUEUE_ARN)
                .build()).attributes().get(QueueAttributeName.QUEUE_ARN);
    }

    static void setPolicy(String url, String arn) {
        String policy = String.format(
                "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\"," +
                "\"Principal\":{\"Service\":\"sns.amazonaws.com\"}," +
                "\"Action\":\"sqs:SendMessage\",\"Resource\":\"%s\"," +
                "\"Condition\":{\"ArnEquals\":{\"aws:SourceArn\":\"%s\"}}}]}",
                arn, topicArn);
        sqs.setQueueAttributes(SetQueueAttributesRequest.builder()
                .queueUrl(url).attributes(Map.of(QueueAttributeName.POLICY, policy)).build());
    }

    static String receive(String url) {
        ReceiveMessageResponse r = sqs.receiveMessage(req -> req
                .queueUrl(url).maxNumberOfMessages(1).waitTimeSeconds(3));
        if (r.messages().isEmpty()) return null;
        Message msg = r.messages().get(0);
        sqs.deleteMessage(req -> req.queueUrl(url).receiptHandle(msg.receiptHandle()));
        return msg.body();
    }
}
