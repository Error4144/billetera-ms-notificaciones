package local.billetera.notificaciones.domain;

import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.YearMonth;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Pure RN-11 evaluation. Transport, revision ordering and durable deduplication belong to adapters. */
public final class AlertEvaluator {
    private AlertEvaluator() { }

    public enum Type { PRESUPUESTO_UMBRAL, VENCIMIENTO_PROXIMO, PAGO_VENCIDO }
    public enum CommitmentType { COBRO, PAGO }
    public enum State { PENDIENTE, CONFIRMADO, CANCELADO }

    public record Rules(boolean budgetEnabled, int warningPercentage,
                        boolean upcomingEnabled, int daysAhead, boolean overdueEnabled) {
        public Rules {
            if (warningPercentage < 1 || warningPercentage > 100 || daysAhead < 0 || daysAhead > 30) {
                throw new IllegalArgumentException("Invalid RN-11 rule parameters");
            }
        }
        public static Rules defaults() { return new Rules(true, 80, true, 3, true); }
    }

    /** The adapter must reject older observation/resource revisions before invoking the evaluator. */
    public record Context(UUID userId, UUID resourceId, long preferencesVersion,
                          ZoneId zone, LocalDate localDate, Instant observedAt, Instant validUntil) {
        public Context {
            Objects.requireNonNull(userId);
            Objects.requireNonNull(resourceId);
            Objects.requireNonNull(zone);
            Objects.requireNonNull(localDate);
            Objects.requireNonNull(observedAt);
            Objects.requireNonNull(validUntil);
            if (preferencesVersion < 1 || !validUntil.isAfter(observedAt)
                    || !observedAt.atZone(zone).toLocalDate().equals(localDate)) {
                throw new IllegalArgumentException("Invalid observation context");
            }
        }
        boolean usable(Instant now, long knownPreferencesVersion) {
            if (knownPreferencesVersion < 0) throw new IllegalArgumentException("Invalid preferences version");
            return !now.isBefore(observedAt) && now.isBefore(validUntil)
                    && now.atZone(zone).toLocalDate().equals(localDate)
                    && preferencesVersion >= knownPreferencesVersion;
        }
    }

    public sealed interface Observation permits Budget, Commitment { Context context(); }

    public record Budget(Context context, YearMonth period, boolean active,
                         BigInteger limit, BigInteger spent) implements Observation {
        public Budget {
            Objects.requireNonNull(context);
            Objects.requireNonNull(period);
            Objects.requireNonNull(limit);
            Objects.requireNonNull(spent);
            if (limit.signum() <= 0 || limit.compareTo(BigInteger.valueOf(Long.MAX_VALUE)) > 0
                    || spent.signum() < 0) throw new IllegalArgumentException("Invalid CLP amounts");
        }
    }

    public record Commitment(Context context, CommitmentType type, State state,
                             LocalDate dueDate) implements Observation {
        public Commitment {
            Objects.requireNonNull(context);
            Objects.requireNonNull(type);
            Objects.requireNonNull(state);
            Objects.requireNonNull(dueDate);
        }
    }

    /** Typed historical references; persist the candidate atomically with inbox and semantic key. */
    public sealed interface Reference permits BudgetReference, CommitmentReference { }
    public record BudgetReference(YearMonth period, int warningPercentage) implements Reference { }
    public record CommitmentReference(LocalDate dueDate, CommitmentType type) implements Reference { }
    public record Candidate(UUID userId, UUID resourceId, Type type, Reference reference) {
        public String semanticKey() {
            String suffix = reference instanceof BudgetReference budget
                    ? budget.period() + ":" + budget.warningPercentage()
                    : ((CommitmentReference) reference).dueDate().toString();
            return userId + ":" + type + ":" + resourceId + ":" + suffix;
        }
    }

    /** now is supplied by the server clock, never by an event or browser. */
    public static List<Candidate> evaluate(Observation observation, Rules rules,
                                            Instant now, long knownPreferencesVersion) {
        Objects.requireNonNull(observation);
        Objects.requireNonNull(rules);
        Objects.requireNonNull(now);
        Context context = observation.context();
        if (!context.usable(now, knownPreferencesVersion)) return List.of();
        if (observation instanceof Budget budget) {
            if (rules.budgetEnabled() && budget.active()
                    && budget.period().equals(YearMonth.from(context.localDate()))) {
                return budgetAlert(context.userId(), context.resourceId(), budget.period(), budget.limit(), budget.spent(),
                        rules.warningPercentage()).stream().toList();
            }
        } else if (observation instanceof Commitment commitment && commitment.state() == State.PENDIENTE) {
            long days = ChronoUnit.DAYS.between(context.localDate(), commitment.dueDate());
            Reference reference = new CommitmentReference(commitment.dueDate(), commitment.type());
            if (rules.upcomingEnabled() && days >= 0 && days <= rules.daysAhead()) {
                return List.of(new Candidate(context.userId(), context.resourceId(), Type.VENCIMIENTO_PROXIMO, reference));
            }
            if (rules.overdueEnabled() && commitment.type() == CommitmentType.PAGO && days < 0) {
                return List.of(new Candidate(context.userId(), context.resourceId(), Type.PAGO_VENCIDO, reference));
            }
        }
        return List.of();
    }

    public static Optional<Candidate> budgetAlert(UUID user, UUID budget, YearMonth period, BigInteger limit,
                                                  BigInteger spent, int threshold) {
        if (spent.multiply(BigInteger.valueOf(100)).compareTo(limit.multiply(BigInteger.valueOf(threshold))) < 0) {
            return Optional.empty();
        }
        return Optional.of(new Candidate(user, budget, Type.PRESUPUESTO_UMBRAL, new BudgetReference(period, threshold)));
    }
}
