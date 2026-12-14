package dev.outboxtemplate.outbox;

import java.util.Optional;

/**
 * Convenience SPI for 1-step reliable side effects (e.g. Kafka consumer downstream calls, webhooks, emails).
 *
 * <p>Extends {@link OutboxStepHandler} so Spring auto-discovers it into {@link OutboxEngine} with zero extra
 * wiring, while keeping {@code stepName()} and {@code nextStep()} compiler-enforced on {@link OutboxStepHandler}
 * for multi-step chains. Enqueue callers using {@link StepPayload#singleStep}.
 */
public interface SimpleOutboxHandler extends OutboxStepHandler {

    String DEFAULT_STEP = "EXECUTE";

    @Override
    default String stepName() {
        return DEFAULT_STEP;
    }

    @Override
    default Optional<String> nextStep() {
        return Optional.empty();
    }
}
