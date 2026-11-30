package local.billetera.notificaciones;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="billetera.kafka.enabled",havingValue="true",matchIfMissing=true)
public final class KafkaUsersConsumer extends KafkaEventConsumer {
    public KafkaUsersConsumer(UsersEventProcessor processor, Environment environment) {
        super("usuarios", processor::process, environment);
    }
}
