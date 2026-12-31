package ca.litv.kafkademo;

import ca.litv.kafkademo.config.KafkaTopicConfig;
import ca.litv.kafkademo.consumer.OrderEventConsumer;
import ca.litv.kafkademo.consumer.OrderEventConsumer.ReceivedOrder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EmbeddedKafka(partitions = 3, topics = KafkaTopicConfig.TOPIC_ORDERS)
@TestPropertySource(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
class OrderFlowIntegrationTest {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration NO_RECORD_WINDOW = Duration.ofMillis(750);
    private static final Duration POLL_INTERVAL = Duration.ofMillis(25);

    @LocalServerPort
    private int port;

    @Autowired
    private OrderEventConsumer consumer;

    @Autowired
    private KafkaListenerEndpointRegistry listenerEndpointRegistry;

    private final HttpClient httpClient = HttpClient.newHttpClient();

    @BeforeEach
    void setUp() {
        for (MessageListenerContainer container : listenerEndpointRegistry.getListenerContainers()) {
            ContainerTestUtils.waitForAssignment(container, 3);
        }
        consumer.clear();
    }

    @Test
    void publishesAndConsumesOrderEventEndToEnd() throws Exception {
        String payload = """
                {"orderId":"ord-101","customerId":"cust-42","item":"Espresso Machine","amount":249.00}
                """;

        HttpResponse<String> response = postOrder(payload);

        assertThat(response.statusCode()).isEqualTo(202);
        assertThat(response.body()).contains("ord-101").contains("cust-42");

        ReceivedOrder received = awaitOrder("ord-101", AWAIT_TIMEOUT);
        assertThat(received.event().orderId()).isEqualTo("ord-101");
        assertThat(received.event().customerId()).isEqualTo("cust-42");
        assertThat(received.event().item()).isEqualTo("Espresso Machine");
        assertThat(received.event().amount()).isEqualByComparingTo(new BigDecimal("249.00"));
        assertThat(received.partition()).isBetween(0, 2);
        assertThat(received.offset()).isGreaterThanOrEqualTo(0L);
    }

    @Test
    void routesSameCustomerOrdersToSamePartitionInOrder() throws Exception {
        String firstPayload = """
                {"orderId":"ord-201","customerId":"cust-42","item":"Burr Grinder","amount":129.00}
                """;
        String secondPayload = """
                {"orderId":"ord-202","customerId":"cust-42","item":"Coffee Scale","amount":45.00}
                """;

        assertThat(postOrder(firstPayload).statusCode()).isEqualTo(202);
        assertThat(postOrder(secondPayload).statusCode()).isEqualTo(202);

        ReceivedOrder first = awaitOrder("ord-201", AWAIT_TIMEOUT);
        ReceivedOrder second = awaitOrder("ord-202", AWAIT_TIMEOUT);

        assertThat(first.partition()).isEqualTo(second.partition());
        assertThat(second.offset()).isGreaterThan(first.offset());
    }

    @Test
    void rejectsInvalidOrderPayloadWithoutPublishing() throws Exception {
        String blankCustomer = """
                {"orderId":"ord-bad","customerId":"  ","item":"Mug","amount":12.00}
                """;
        String negativeAmount = """
                {"orderId":"ord-neg","customerId":"cust-99","item":"Mug","amount":-5.00}
                """;
        String blankItem = """
                {"orderId":"ord-blank-item","customerId":"cust-99","item":"","amount":12.00}
                """;
        String zeroAmount = """
                {"orderId":"ord-zero","customerId":"cust-99","item":"Mug","amount":0}
                """;

        assertThat(postOrder(blankCustomer).statusCode()).isEqualTo(400);
        assertThat(postOrder(negativeAmount).statusCode()).isEqualTo(400);
        assertThat(postOrder(blankItem).statusCode()).isEqualTo(400);
        assertThat(postOrder(zeroAmount).statusCode()).isEqualTo(400);

        assertNoOrdersReceived(Set.of("ord-bad", "ord-neg", "ord-blank-item", "ord-zero"), NO_RECORD_WINDOW);
    }

    private HttpResponse<String> postOrder(String jsonPayload) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/api/orders"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(jsonPayload))
                .build();
        return httpClient.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private ReceivedOrder awaitOrder(String orderId, Duration timeout) throws InterruptedException {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadlineNanos) {
            for (ReceivedOrder record : consumer.getReceivedRecords()) {
                if (orderId.equals(record.event().orderId())) {
                    return record;
                }
            }
            Thread.sleep(POLL_INTERVAL.toMillis());
        }
        throw new AssertionError(
                "Timed out after " + timeout + " waiting for orderId=" + orderId
                        + "; received=" + consumer.getReceivedRecords()
        );
    }

    private void assertNoOrdersReceived(Set<String> forbiddenOrderIds, Duration window) throws InterruptedException {
        long deadlineNanos = System.nanoTime() + window.toNanos();
        while (System.nanoTime() < deadlineNanos) {
            List<ReceivedOrder> leaked = consumer.getReceivedRecords().stream()
                    .filter(record -> forbiddenOrderIds.contains(record.event().orderId()))
                    .toList();
            assertThat(leaked).isEmpty();
            Thread.sleep(POLL_INTERVAL.toMillis());
        }
    }
}
