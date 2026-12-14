package dev.outboxtemplate.outbox;

import java.util.Optional;

/**
 * Extension point for multi-step outbox jobs (implement as a Spring @Component — never touch db-scheduler or SQL).
 * For 1-step side effects (e.g. Kafka consumer calls), implement {@link SimpleOutboxHandler} instead.
 */
public interface OutboxStepHandler {

    /** Logical job type (e.g. "ORDER_FULFILLMENT", "SEND_RECEIPT"). */
    String jobType();

    /** Stable step name persisted in JSON (refactor Java class names freely). */
    String stepName();

    /** Next step in the chain, or Optional.empty() for a terminal or 1-step job. */
    Optional<String> nextStep();

    /**
     * Per-handler maximum total attempts (1 initial attempt + {@code maxAttempts - 1} retries)
     * before parking in {@code outbox_dead_letters}. Defaults to {@code outbox.max-attempts}.
     */
    default int maxAttempts(int globalDefault) {
        return globalDefault;
    }

    /** Runs OUTSIDE any DB transaction. Classify transient vs. fatal errors into StepOutcome. */
    StepOutcome execute(StepPayload payload);
}
