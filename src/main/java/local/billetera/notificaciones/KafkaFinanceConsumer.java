package local.billetera.notificaciones;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="billetera.kafka.finanzas-enabled",havingValue="true")
public final class KafkaFinanceConsumer extends KafkaEventConsumer {
    public KafkaFinanceConsumer(FinanceEventProcessor processor, Environment environment) {
        super("finanzas", processor::process, environment);
    }
}
