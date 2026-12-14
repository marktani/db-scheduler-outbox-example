package dev.outboxtemplate.outbox;

import com.github.kagkarlsson.scheduler.serializer.Serializer;
import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Fast pure unit tests (no Spring/Docker) for OutboxEngine startup validation,
 * StepPayload guardrails, and error truncation.
 */
class OutboxValidationTest {

    @Test
    void buildAndValidateHandlers_rejectsDuplicateJobTypeAndStep() {
        List<OutboxStepHandler> handlers = List.of(
                stub("FLOW_A", "STEP_1", Optional.empty()),
                stub("FLOW_A", "STEP_1", Optional.empty())
        );

        assertThatThrownBy(() -> OutboxEngine.buildAndValidateHandlers(handlers))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Duplicate OutboxStepHandler");
    }

    @Test
    void buildAndValidateHandlers_rejectsBrokenNextStepTarget() {
        List<OutboxStepHandler> handlers = List.of(
                stub("FLOW_A", "STEP_1", Optional.of("STEP_DOES_NOT_EXIST"))
        );

        assertThatThrownBy(() -> OutboxEngine.buildAndValidateHandlers(handlers))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Broken step chain");
    }

    @Test
    void buildAndValidateHandlers_rejectsSelfLoop() {
        List<OutboxStepHandler> handlers = List.of(
                stub("FLOW_A", "STEP_1", Optional.of("STEP_1"))
        );

        assertThatThrownBy(() -> OutboxEngine.buildAndValidateHandlers(handlers))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Cycle detected");
    }

    @Test
    void buildAndValidateHandlers_rejectsMultiHopCycle() {
        List<OutboxStepHandler> handlers = List.of(
                stub("FLOW_A", "STEP_1", Optional.of("STEP_2")),
                stub("FLOW_A", "STEP_2", Optional.of("STEP_3")),
                stub("FLOW_A", "STEP_3", Optional.of("STEP_2"))
        );

        assertThatThrownBy(() -> OutboxEngine.buildAndValidateHandlers(handlers))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Cycle detected");
    }

    @Test
    void indexCallbacks_rejectsDuplicateJobType() {
        List<OutboxLifecycleCallback> callbacks = List.of(
                callback("FLOW_A"),
                callback("FLOW_A")
        );

        assertThatThrownBy(() -> OutboxEngine.indexCallbacks(callbacks))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Duplicate OutboxLifecycleCallback");
    }

    @Test
    void stepPayload_validatesRequiredFieldsAndRefusesJavaBinarySerialization() {
        assertThat(Serializable.class.isAssignableFrom(StepPayload.class)).isFalse();

        StepPayload normalized = new StepPayload("agg-1", "JOB", "STEP", null);
        assertThat(normalized.payloadJson()).isEqualTo("{}");

        assertThatThrownBy(() -> new StepPayload(" ", "JOB", "STEP", "{}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("aggregateId");
        assertThatThrownBy(() -> new StepPayload("agg-1", null, "STEP", "{}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("jobType");
        assertThatThrownBy(() -> new StepPayload("agg-1", "JOB", "", "{}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stepName");
    }

    @Test
    void truncateError_capsOversizedMessages() {
        String huge = "x".repeat(5000);
        String truncated = OutboxEngine.truncateError(huge);

        assertThat(truncated).endsWith("... [truncated]");
        assertThat(truncated.length()).isLessThan(2050);
        assertThat(OutboxEngine.truncateError("short")).isEqualTo("short");
        assertThat(OutboxEngine.truncateError(null)).isNull();
    }

    @Test
    void stepOutcome_normalizesInvalidReasonsToUnspecifiedAndPreservesLegacyConstructors() {
        assertThat(new StepOutcome.Succeeded().reason()).isEqualTo(StepOutcome.UNSPECIFIED);
        assertThat(new StepOutcome.Succeeded("SKIPPED_NOT_REQUIRED", "no work").reason()).isEqualTo("SKIPPED_NOT_REQUIRED");
        assertThat(new StepOutcome.Reconciled("detail only").reason()).isEqualTo(StepOutcome.UNSPECIFIED);
        assertThat(new StepOutcome.Reconciled("ALREADY_APPLIED", "ok").reason()).isEqualTo("ALREADY_APPLIED");
        assertThat(new StepOutcome.RetryableFailure("503").reason()).isEqualTo(StepOutcome.UNSPECIFIED);
        assertThat(new StepOutcome.FatalAbort("OUT_OF_STOCK", "none").reason()).isEqualTo("OUT_OF_STOCK");

        // Invalid patterns normalize to UNSPECIFIED
        assertThat(new StepOutcome.FatalAbort("lowercase", "x").reason()).isEqualTo(StepOutcome.UNSPECIFIED);
        assertThat(new StepOutcome.FatalAbort("HAS SPACE", "x").reason()).isEqualTo(StepOutcome.UNSPECIFIED);
        assertThat(new StepOutcome.FatalAbort("1STARTS_WITH_DIGIT", "x").reason()).isEqualTo(StepOutcome.UNSPECIFIED);
        assertThat(new StepOutcome.FatalAbort("", "x").reason()).isEqualTo(StepOutcome.UNSPECIFIED);
        assertThat(new StepOutcome.FatalAbort(null, "x").reason()).isEqualTo(StepOutcome.UNSPECIFIED);
        assertThat(new StepOutcome.FatalAbort("A".repeat(65), "x").reason()).isEqualTo(StepOutcome.UNSPECIFIED);
        assertThat(new StepOutcome.FatalAbort("A".repeat(64), "x").reason()).isEqualTo("A".repeat(64));
    }

    @Test
    void dedicatedSerializer_ignoresUnknownPropertiesIndependentlyOfAppObjectMapper() {
        Serializer serializer = new OutboxConfig().dbSchedulerSerializer();
        String jsonWithExtraField = """
                {"aggregateId":"agg-1","jobType":"JOB","stepName":"STEP","payloadJson":"{}","futureField":123}
                """;

        StepPayload decoded = serializer.deserialize(StepPayload.class, jsonWithExtraField.getBytes(StandardCharsets.UTF_8));
        assertThat(decoded).isEqualTo(new StepPayload("agg-1", "JOB", "STEP", "{}"));
    }

    private static OutboxStepHandler stub(String jobType, String stepName, Optional<String> nextStep) {
        return new OutboxStepHandler() {
            @Override
            public String jobType() {
                return jobType;
            }

            @Override
            public String stepName() {
                return stepName;
            }

            @Override
            public Optional<String> nextStep() {
                return nextStep;
            }

            @Override
            public StepOutcome execute(StepPayload payload) {
                return new StepOutcome.Succeeded();
            }
        };
    }

    private static OutboxLifecycleCallback callback(String jobType) {
        return new OutboxLifecycleCallback() {
            @Override
            public String jobType() {
                return jobType;
            }

            @Override
            public void onJobCompleted(StepPayload finalStep) {
            }

            @Override
            public void onJobDeadLettered(StepPayload failedStep, String errorMessage) {
            }
        };
    }
}
