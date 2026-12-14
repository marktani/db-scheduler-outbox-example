package dev.outboxtemplate.example;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.outboxtemplate.outbox.StepOutcome;
import dev.outboxtemplate.outbox.StepPayload;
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
    public StepOutcome execute(StepPayload payload) {
        Optional<OrderRepository.OrderData> parsed = OrderFulfillmentService.readOrderData(objectMapper, payload);
        if (parsed.isEmpty()) {
            return new StepOutcome.FatalAbort("Corrupt OrderData JSON for order=" + payload.aggregateId());
        }
        try {
            apis.chargePayment(payload.aggregateId(), parsed.get().amountCents(), payload.idempotencyKey());
            return new StepOutcome.Succeeded();
        } catch (Exception ex) {
            return new StepOutcome.RetryableFailure(ex.getMessage());
        }
    }
}
