package dev.outboxtemplate.example;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.outboxtemplate.outbox.OutboxStarter;
import dev.outboxtemplate.outbox.StepPayload;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

/**
 * Toy e-commerce service showing transactional CAS + outboxStarter.enqueue(...) in one ACID TX.
 */
@Service
public class OrderFulfillmentService {

    public static final String JOB_TYPE = "ORDER_FULFILLMENT";

    private final OrderRepository orderRepository;
    private final OutboxStarter outboxStarter;
    private final ObjectMapper objectMapper;

    public OrderFulfillmentService(
            OrderRepository orderRepository,
            OutboxStarter outboxStarter,
            ObjectMapper objectMapper
    ) {
        this.orderRepository = orderRepository;
        this.outboxStarter = outboxStarter;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public UUID createOrder(String sku, int amountCents) {
        UUID orderId = UUID.randomUUID();
        orderRepository.insert(orderId, sku, amountCents);
        return orderId;
    }

    @Transactional
    public boolean startFulfillment(UUID orderId) {
        Optional<OrderRepository.OrderData> started = orderRepository.tryStartProcessing(orderId);
        if (started.isEmpty()) {
            return false;
        }

        outboxStarter.enqueue(new StepPayload(
                orderId.toString(),
                JOB_TYPE,
                OrderStep.RESERVE_INVENTORY.name(),
                toJson(started.get())
        ));
        return true;
    }

    @Transactional
    public boolean enqueueReceiptNotification(UUID orderId) {
        // No PII in payloadJson — handler loads/targets by aggregateId using SimpleOutboxHandler.
        return outboxStarter.enqueue(StepPayload.singleStep(orderId.toString(), SendReceiptHandler.JOB_TYPE));
    }

    public static Optional<OrderRepository.OrderData> readOrderData(ObjectMapper mapper, StepPayload payload) {
        try {
            return Optional.of(mapper.readValue(payload.payloadJson(), OrderRepository.OrderData.class));
        } catch (JsonProcessingException e) {
            return Optional.empty();
        }
    }

    private String toJson(OrderRepository.OrderData data) {
        try {
            return objectMapper.writeValueAsString(data);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize OrderData", e);
        }
    }
}
