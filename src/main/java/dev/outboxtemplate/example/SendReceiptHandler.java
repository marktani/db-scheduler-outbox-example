package dev.outboxtemplate.example;

import dev.outboxtemplate.outbox.SimpleOutboxHandler;
import dev.outboxtemplate.outbox.StepOutcome;
import dev.outboxtemplate.outbox.StepPayload;
import org.springframework.stereotype.Component;

/**
 * Toy 1-step independent side-effect handler using {@link SimpleOutboxHandler}
 * (only jobType() + execute() required) while sharing the same outbox engine, DLQ, and redrive API.
 */
@Component
public class SendReceiptHandler implements SimpleOutboxHandler {

    public static final String JOB_TYPE = "SEND_RECEIPT";

    private final FakeEcommerceApis apis;

    public SendReceiptHandler(FakeEcommerceApis apis) {
        this.apis = apis;
    }

    @Override
    public String jobType() {
        return JOB_TYPE;
    }

    @Override
    public int maxAttempts(int globalDefault) {
        return 2; // custom per-handler total-attempt budget
    }

    @Override
    public StepOutcome execute(StepPayload payload) {
        try {
            apis.sendReceipt(payload.aggregateId(), payload.idempotencyKey());
            return new StepOutcome.Succeeded("RECEIPT_SENT", null);
        } catch (Exception ex) {
            return new StepOutcome.RetryableFailure("EMAIL_PROVIDER_UNAVAILABLE", ex.getMessage());
        }
    }
}
