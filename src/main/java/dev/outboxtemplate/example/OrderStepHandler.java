package dev.outboxtemplate.example;

import dev.outboxtemplate.outbox.OutboxStepHandler;

import java.util.Optional;

/**
 * Domain-specific sub-interface backed by {@link OrderStep} so each step handler
 * only implements {@code step()} and {@code execute()} without repeating chain metadata.
 */
interface OrderStepHandler extends OutboxStepHandler {

    OrderStep step();

    @Override
    default String jobType() {
        return OrderFulfillmentService.JOB_TYPE;
    }

    @Override
    default String stepName() {
        return step().name();
    }

    @Override
    default Optional<String> nextStep() {
        return step().next().map(Enum::name);
    }
}
