package dev.outboxtemplate.example;

import dev.outboxtemplate.outbox.OutboxJobCallback;
import dev.outboxtemplate.outbox.OutboxStep;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Component
public class OrderJobCallback implements OutboxJobCallback {

    private final OrderRepository orderRepository;

    public OrderJobCallback(OrderRepository orderRepository) {
        this.orderRepository = orderRepository;
    }

    @Override
    public String jobType() {
        return OrderFulfillmentService.JOB_TYPE;
    }

    @Override
    @Transactional
    public void onJobCompleted(OutboxStep finalStep) {
        orderRepository.markShipped(UUID.fromString(finalStep.aggregateId()));
    }

    @Override
    @Transactional
    public void onJobDeadLettered(OutboxStep failedStep, String errorMessage) {
        orderRepository.markFailed(UUID.fromString(failedStep.aggregateId()));
    }

    @Override
    @Transactional
    public void onJobRedriven(OutboxStep redrivenStep) {
        orderRepository.markProcessingForRedrive(UUID.fromString(redrivenStep.aggregateId()));
    }
}
