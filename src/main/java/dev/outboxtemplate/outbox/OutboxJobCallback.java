package dev.outboxtemplate.outbox;

/**
 * Optional job-level lifecycle callback for updating your local entity when a job completes
 * (final step finishes), enters the dead-letter queue, or is redriven by an operator.
 *
 * <p>Implementing this SPI is optional (e.g. 1-step fire-and-forget side effects can omit it).
 * Once a domain opts in, {@link #onJobCompleted} and {@link #onJobDeadLettered} are both required
 * so the compiler forces handling both terminal states (preventing entities stuck in PROCESSING).
 */
public interface OutboxJobCallback {

    String jobType();

    /**
     * Called once after the final step succeeds (runs outside db-scheduler's TX — annotate with {@code @Transactional}
     * and keep idempotent in case the pod crashes right before {@code scheduled_tasks} removal).
     */
    void onJobCompleted(OutboxStep finalStep);

    /**
     * Called inside {@link OutboxDeadLetterService#parkDead}'s {@code @Transactional} boundary,
     * committing atomically with the {@code outbox_dead_letters} upsert.
     */
    void onJobDeadLettered(OutboxStep failedStep, String errorMessage);

    /**
     * Optional (default no-op): override if redriving a dead job should flip your domain status back
     * (e.g. FAILED -> PROCESSING). Runs inside {@link OutboxDeadLetterService#redrive}'s {@code @Transactional}.
     */
    default void onJobRedriven(OutboxStep redrivenStep) {
    }
}
