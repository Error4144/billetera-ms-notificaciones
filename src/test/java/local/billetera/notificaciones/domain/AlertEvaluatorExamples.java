package local.billetera.notificaciones.domain;

import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.YearMonth;
import java.time.ZoneId;
import java.util.List;
import java.util.UUID;
import static local.billetera.notificaciones.domain.AlertEvaluator.*;

/** Executable contract scenarios without Spring, Kafka, PostgreSQL or third-party test libraries. */
public final class AlertEvaluatorExamples {
    private static final Instant NOW = Instant.parse("2026-11-28T15:01:00Z");
    private static final UUID USER = UUID.fromString("11111111-1111-4111-8111-111111111111");
    private static final UUID BUDGET = UUID.fromString("55555555-5555-4555-8555-555555555555");
    private static final UUID COMMITMENT = UUID.fromString("77777777-7777-4777-8777-777777777777");
    private static int cases;
    private AlertEvaluatorExamples() { }

    private static Context context(UUID resource) {
        return new Context(USER, resource, 2, ZoneId.of("America/Santiago"), LocalDate.parse("2026-11-28"),
                Instant.parse("2026-11-28T15:00:00Z"), Instant.parse("2026-11-28T15:05:00Z"));
    }
    private static Budget budget(String spent) {
        return new Budget(context(BUDGET), YearMonth.of(2026, 11), true,
                BigInteger.valueOf(100000), new BigInteger(spent));
    }
    private static Commitment commitment(CommitmentType type, State state, int days) {
        return new Commitment(context(COMMITMENT), type, state, LocalDate.parse("2026-11-28").plusDays(days));
    }
    private static void check(String name, boolean condition) {
        if (!condition) throw new AssertionError(name);
        cases++;
        System.out.println("OK " + name);
    }
    private static void expect(String name, Observation observation, Rules rules, Type... types) {
        check(name, evaluate(observation, rules, NOW, 2).stream().map(Candidate::type).toList().equals(List.of(types)));
    }
    private static void invalid(String name, Runnable operation) {
        try { operation.run(); } catch (IllegalArgumentException expected) { check(name, true); return; }
        throw new AssertionError(name);
    }

    public static void main(String[] args) {
        Rules defaults = Rules.defaults();
        expect("JSON presupuesto: 80000/100000", budget("80000"), defaults, Type.PRESUPUESTO_UMBRAL);
        expect("below threshold", budget("79999"), defaults);
        expect("above threshold", budget("100001"), defaults, Type.PRESUPUESTO_UMBRAL);
        expect("budget disabled", budget("80000"), new Rules(false,80,true,3,true));
        expect("threshold 1 percent", budget("1000"), new Rules(true,1,true,3,true), Type.PRESUPUESTO_UMBRAL);
        expect("threshold 100 percent", budget("100000"), new Rules(true,100,true,3,true), Type.PRESUPUESTO_UMBRAL);
        expect("previous month", new Budget(context(BUDGET),YearMonth.of(2026,10),true,BigInteger.ONE,BigInteger.TEN), defaults);
        expect("inactive budget", new Budget(context(BUDGET),YearMonth.of(2026,11),false,BigInteger.ONE,BigInteger.TEN), defaults);
        expect("exact amounts beyond floating precision", new Budget(context(BUDGET),YearMonth.of(2026,11),true,
                BigInteger.valueOf(Long.MAX_VALUE), new BigInteger("922337203685477580700")), defaults, Type.PRESUPUESTO_UMBRAL);
        expect("JSON compromiso: PAGO in two days", commitment(CommitmentType.PAGO,State.PENDIENTE,2), defaults, Type.VENCIMIENTO_PROXIMO);
        expect("COBRO included", commitment(CommitmentType.COBRO,State.PENDIENTE,3), defaults, Type.VENCIMIENTO_PROXIMO);
        expect("outside window", commitment(CommitmentType.PAGO,State.PENDIENTE,4), defaults);
        expect("due today is upcoming", commitment(CommitmentType.PAGO,State.PENDIENTE,0), defaults, Type.VENCIMIENTO_PROXIMO);
        expect("overdue payment", commitment(CommitmentType.PAGO,State.PENDIENTE,-1), defaults, Type.PAGO_VENCIDO);
        expect("overdue COBRO excluded", commitment(CommitmentType.COBRO,State.PENDIENTE,-1), defaults);
        expect("confirmed excluded", commitment(CommitmentType.PAGO,State.CONFIRMADO,-1), defaults);
        expect("cancelled excluded", commitment(CommitmentType.PAGO,State.CANCELADO,1), defaults);
        expect("zero-day window", commitment(CommitmentType.PAGO,State.PENDIENTE,1), new Rules(true,80,true,0,true));
        expect("30-day boundary", commitment(CommitmentType.PAGO,State.PENDIENTE,30), new Rules(true,80,true,30,true), Type.VENCIMIENTO_PROXIMO);
        expect("upcoming disabled", commitment(CommitmentType.PAGO,State.PENDIENTE,0),new Rules(true,80,false,3,true));
        expect("overdue disabled", commitment(CommitmentType.PAGO,State.PENDIENTE,-1),new Rules(true,80,true,3,false));
        check("expired at exact boundary", evaluate(budget("80000"),defaults,context(BUDGET).validUntil(),2).isEmpty());
        check("future observation rejected",evaluate(budget("80000"),defaults,Instant.parse("2026-11-28T14:59:00Z"),2).isEmpty());
        check("older preferences rejected",evaluate(budget("80000"),defaults,NOW,3).isEmpty());
        Context midnight = new Context(USER,BUDGET,2,ZoneId.of("America/Santiago"),LocalDate.parse("2026-11-28"),
                Instant.parse("2026-11-29T02:59:00Z"),Instant.parse("2026-11-29T03:05:00Z"));
        Budget oldDay = new Budget(midnight,YearMonth.of(2026,11),true,BigInteger.ONE,BigInteger.TEN);
        check("local midnight invalidates even before TTL",evaluate(oldDay,defaults,Instant.parse("2026-11-29T03:00:00Z"),2).isEmpty());
        Candidate candidate = evaluate(budget("80000"),defaults,NOW,2).get(0);
        check("repeat keeps semantic key",candidate.semanticKey().equals(evaluate(budget("90000"),defaults,NOW,2).get(0).semanticKey()));
        Context other = new Context(UUID.randomUUID(),BUDGET,2,midnight.zone(),context(BUDGET).localDate(),context(BUDGET).observedAt(),context(BUDGET).validUntil());
        Candidate otherCandidate = evaluate(new Budget(other,YearMonth.of(2026,11),true,BigInteger.ONE,BigInteger.TEN),defaults,NOW,2).get(0);
        check("semantic key separates owners",!candidate.semanticKey().equals(otherCandidate.semanticKey()));
        invalid("zero threshold rejected",() -> new Rules(true,0,true,3,true));
        invalid("101 threshold rejected",() -> new Rules(true,101,true,3,true));
        invalid("negative window rejected",() -> new Rules(true,80,true,-1,true));
        invalid("31-day window rejected",() -> new Rules(true,80,true,31,true));
        invalid("negative spent rejected",() -> budget("-1"));
        invalid("zero limit rejected",() -> new Budget(context(BUDGET),YearMonth.of(2026,11),true,BigInteger.ZERO,BigInteger.ONE));
        invalid("inconsistent local date rejected",() -> new Context(USER,BUDGET,2,ZoneId.of("America/Santiago"),LocalDate.parse("2026-11-29"),context(BUDGET).observedAt(),context(BUDGET).validUntil()));
        System.out.println(cases + " executable scenarios passed; no external services used.");
    }
}
