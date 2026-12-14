package dev.outboxtemplate.outbox;

import com.github.kagkarlsson.scheduler.Scheduler;
import com.github.kagkarlsson.scheduler.SchedulerClient;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Instant;

/**
 * Single transactional entrypoint for scheduling into db-scheduler (`Propagation.MANDATORY`).
 * Uses `task_instance = jobType:aggregateId` so Postgres PK enforces at most 1 active run per (jobType, aggregateId).
 *
 * JPA note: call `jpaRepo.saveAndFlush(...)` before `enqueue(...)` inside the same @Transactional method.
 */
@Service
public class OutboxStarter {

    private final SchedulerClient transactionalSchedulerClient;
    private final StepHistoryRepository historyRepository;
    // ObjectProvider breaks a circular startup dependency (Scheduler depends on CustomTask -> OutboxDeadLetterService -> OutboxStarter).
    private final ObjectProvider<Scheduler> schedulerProvider;
    // TODO (JPA prod service): inject jakarta.persistence.EntityManager here and call entityManager.flush()
    // at the start of enqueue(...) so callers can never forget jpaRepo.saveAndFlush(...)!

    public OutboxStarter(
            @Qualifier("transactionalSchedulerClient") SchedulerClient transactionalSchedulerClient,
            StepHistoryRepository historyRepository,
            ObjectProvider<Scheduler> schedulerProvider
    ) {
        this.transactionalSchedulerClient = transactionalSchedulerClient;
        this.historyRepository = historyRepository;
        this.schedulerProvider = schedulerProvider;
    }

    /**
     * Enqueues the initial step inside the caller's active DB transaction.
     * Propagation.MANDATORY fails fast (IllegalTransactionStateException) if the caller forgot
     * @Transactional, preventing silent dual-writes between domain state and `scheduled_tasks`.
     *
     * <p><b>JPA WARNING:</b> Call {@code jpaRepo.saveAndFlush(...)} (or {@code entityManager.flush()})
     * right before {@code enqueue(...)} so Hibernate writes &amp; validates DB constraints BEFORE
     * inserting into {@code scheduled_tasks} (or inject {@code EntityManager} here in prod and flush automatically).
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean enqueue(StepPayload initialStep) {
        // TODO (JPA prod service): entityManager.flush();
        return schedule(initialStep, Instant.now(), StepHistoryRepository.Outcome.ENQUEUED, "producer", null);
    }

    /**
     * Package-private hook called only by {@link OutboxDeadLetterService#redrive} inside its active TX
     * so marking the DLQ row REDRIVEN, scheduling ONLY the failed step (optionally staggered via {@code runAt}),
     * and recording operator audit history commit or roll back atomically.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    boolean scheduleRedrive(StepPayload step, Instant runAt, String operatorId, String reason) {
        return schedule(step, runAt, StepHistoryRepository.Outcome.REDRIVEN, "operator:" + operatorId, reason);
    }

    private boolean schedule(
            StepPayload step,
            Instant runAt,
            StepHistoryRepository.Outcome historyOutcome,
            String actor,
            String note
    ) {
        // Enforces at most 1 active run per (jobType, aggregateId); cross-workflow rules belong in your domain status CAS.
        String taskInstance = step.jobType() + ":" + step.aggregateId();
        // scheduleIfNotExists avoids duplicate-key rollbacks on redelivered Kafka messages while a task is already active.
        boolean scheduled = transactionalSchedulerClient.scheduleIfNotExists(
                OutboxEngine.TASK_DESCRIPTOR.instance(taskInstance).data(step).build(),
                runAt
        );
        if (!scheduled) {
            return false;
        }
        historyRepository.append(step, 0, historyOutcome, StepOutcome.UNSPECIFIED, 0L, actor, note);

        // Wake the local poller ONLY after Postgres COMMIT (before commit, MVCC hides the row from worker threads; on rollback, no wasted poll).
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    Scheduler scheduler = schedulerProvider.getIfAvailable();
                    if (scheduler != null) {
                        scheduler.triggerCheckForDueExecutions();
                    }
                }
            });
        }
        return true;
    }
}
