package dev.outboxtemplate.example;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.outboxtemplate.outbox.OutboxStep;
import dev.outboxtemplate.outbox.StepOutcome;
import org.springframework.stereotype.Component;

import java.util.Optional;

@Component
public class ChargePaymentHandler implements OrderStepHandler {

    private final FakeEcommerceApis apis;
    private final ObjectMapper objectMapper;

    public ChargePaymentHandler(FakeEcommerceApis apis, ObjectMapper objectMapper) {
        this.apis = apis;
        this.objectMapper = objectMapper;
    }

    @Override
    public OrderStep step() {
        return OrderStep.CHARGE_PAYMENT;
    }

    @Override
    public StepOutcome execute(OutboxStep step) {
        Optional<OrderRepository.OrderData> parsed = OrderFulfillmentService.readOrderData(objectMapper, step);
        if (parsed.isEmpty()) {
            return new StepOutcome.FatalAbort("Corrupt OrderData JSON for order=" + step.aggregateId());
        }
        try {
            apis.chargePayment(step.aggregateId(), parsed.get().amountCents(), step.idempotencyKey());
            return new StepOutcome.Succeeded();
        } catch (Exception ex) {
            return new StepOutcome.RetryableFailure(ex.getMessage());
        }
    }
}
