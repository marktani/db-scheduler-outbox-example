package dev.outboxtemplate.example;

import dev.outboxtemplate.outbox.OutboxLifecycleCallback;
import dev.outboxtemplate.outbox.StepPayload;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Component
public class OrderLifecycleCallback implements OutboxLifecycleCallback {

    private final OrderRepository orderRepository;

    public OrderLifecycleCallback(OrderRepository orderRepository) {
        this.orderRepository = orderRepository;
    }

    @Override
    public String jobType() {
        return OrderFulfillmentService.JOB_TYPE;
    }

    @Override
    @Transactional
    public void onJobCompleted(StepPayload finalStep) {
        orderRepository.markShipped(UUID.fromString(finalStep.aggregateId()));
    }

    @Override
    @Transactional
    public void onJobDeadLettered(StepPayload failedStep, String errorMessage) {
        orderRepository.markFailed(UUID.fromString(failedStep.aggregateId()));
    }

    @Override
    @Transactional
    public void onJobRedriven(StepPayload redrivenStep) {
        orderRepository.markProcessingForRedrive(UUID.fromString(redrivenStep.aggregateId()));
    }
}
