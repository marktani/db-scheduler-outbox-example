package dev.outboxtemplate.outbox;

import java.util.Optional;

/**
 * Test-only bridge inside {@code dev.outboxtemplate.outbox} to exercise package-private
 * {@link OutboxDeadLetterService#parkDead} and {@link OutboxDeadLetterService#resolveActiveIfPresent}
 * directly against real Postgres (including simulated crash-window replays).
 */
public final class OutboxTestSupport {

    private OutboxTestSupport() {
    }

    public static DeadLetterRepository.DeadLetter parkDead(
            OutboxDeadLetterService service,
            OutboxStep step,
            String reason,
            String errorMessage,
            int attempts,
            String actor
    ) {
        return service.parkDead(step, reason, errorMessage, attempts, 10L, actor, StepHistoryRepository.Outcome.DEAD_LETTERED);
    }

    public static Optional<DeadLetterRepository.DeadLetter> resolveActiveIfPresent(
            OutboxDeadLetterService service,
            OutboxStep step,
            String note
    ) {
        return service.resolveActiveIfPresent(step, note);
    }
}
