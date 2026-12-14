package dev.outboxtemplate.outbox;

import java.util.regex.Pattern;

/**
 * Exhaustive result returned by every OutboxStepHandler (compiler-checked switch in OutboxEngine).
 *
 * <p>Every outcome carries a bounded, low-cardinality {@code reason} code matching {@code [A-Z][A-Z0-9_]{0,63}}
 * (invalid/blank values normalize to {@link #UNSPECIFIED}) and an optional human-readable {@code detail}.
 * Always use static constants for {@code reason} — never embed IDs or dynamic values (protects Prometheus cardinality).
 */
public sealed interface StepOutcome permits
        StepOutcome.Succeeded,
        StepOutcome.Reconciled,
        StepOutcome.RetryableFailure,
        StepOutcome.FatalAbort {

    String UNSPECIFIED = "UNSPECIFIED";
    String UNCAUGHT_EXCEPTION = "UNCAUGHT_EXCEPTION";
    String UNREGISTERED_HANDLER = "UNREGISTERED_HANDLER";
    Pattern REASON_PATTERN = Pattern.compile("[A-Z][A-Z0-9_]{0,63}");

    String reason();

    String detail();

    static String normalizeReason(String reason) {
        return (reason != null && REASON_PATTERN.matcher(reason).matches()) ? reason : UNSPECIFIED;
    }

    record Succeeded(String reason, String detail) implements StepOutcome {
        public Succeeded {
            reason = normalizeReason(reason);
        }

        public Succeeded() {
            this(UNSPECIFIED, null);
        }

        public Succeeded(String reason) {
            this(reason, null);
        }
    }

    record Reconciled(String reason, String detail) implements StepOutcome {
        public Reconciled {
            reason = normalizeReason(reason);
        }

        public Reconciled(String detail) {
            this(UNSPECIFIED, detail);
        }
    }

    record RetryableFailure(String reason, String detail) implements StepOutcome {
        public RetryableFailure {
            reason = normalizeReason(reason);
        }

        public RetryableFailure(String detail) {
            this(UNSPECIFIED, detail);
        }

        public String errorMessage() {
            return detail;
        }
    }

    record FatalAbort(String reason, String detail) implements StepOutcome {
        public FatalAbort {
            reason = normalizeReason(reason);
        }

        public FatalAbort(String detail) {
            this(UNSPECIFIED, detail);
        }

        public String errorMessage() {
            return detail;
        }
    }
}
