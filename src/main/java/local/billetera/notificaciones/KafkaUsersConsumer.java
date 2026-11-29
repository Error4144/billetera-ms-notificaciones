package local.billetera.notificaciones;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Pattern;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="billetera.kafka.enabled",havingValue="true",matchIfMissing=true)
public final class KafkaUsersConsumer implements SmartLifecycle {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaUsersConsumer.class);
    private final UsersEventProcessor processor;
    private final Properties properties = new Properties();
    private final String topic;
    private volatile boolean running;
    private volatile KafkaConsumer<byte[],byte[]> consumer;
    private Thread thread;
    public KafkaUsersConsumer(UsersEventProcessor processor, Environment environment) {
        this.processor = processor;
        topic = environment.getProperty("billetera.kafka.usuarios-topic","billetera.usuarios.eventos.v1");
        String group = environment.getProperty("billetera.kafka.usuarios-group","billetera.notificaciones.usuarios.v1");
        if (topic.length() > 249 || topic.equals(".") || topic.equals("..") || !topic.matches("[A-Za-z0-9._-]+")
                || !group.matches("[A-Za-z0-9._-]{1,200}")) throw new IllegalArgumentException("Invalid Kafka topic/group");
        String brokers = environment.getProperty("billetera.kafka.brokers","kafka:9092");
        var address = Pattern.compile("(?:[A-Za-z0-9.-]+|\\[[0-9a-fA-F:]+\\]):([1-9][0-9]{0,4})");
        for (String broker : brokers.split(",",-1)) {
            var match = address.matcher(broker.trim());
            if (!match.matches() || Integer.parseInt(match.group(1)) > 65535) throw new IllegalArgumentException("Invalid Kafka broker");
        }
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,brokers);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG,group);
        properties.put(ConsumerConfig.CLIENT_ID_CONFIG,"ms-notificaciones-usuarios");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,ByteArrayDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,ByteArrayDeserializer.class);
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,false);
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"earliest");
        properties.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG,false);
        properties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG,1);
        properties.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG,5000);
    }
    @Override public synchronized void start() {
        if (running) return;
        running = true;
        thread = new Thread(this::consume,"usuarios-kafka-consumer");
        thread.setDaemon(true); thread.start();
    }
    private void consume() {
        while (running) {
            KafkaConsumer<byte[],byte[]> client = null;
            try {
                client = new KafkaConsumer<>(properties);
                consumer = client;
                if (!running) return;
                client.subscribe(List.of(topic));
                while (running) {
                    var records = client.poll(Duration.ofMillis(500));
                    for (var record : records) {
                        var partition = new TopicPartition(record.topic(),record.partition());
                        try {
                            var outcome = processor.process(record);
                            client.commitSync(Map.of(partition,new OffsetAndMetadata(record.offset()+1,record.leaderEpoch(),"")),Duration.ofSeconds(5));
                            LOG.info("Users event processed topic={} partition={} offset={} outcome={}",record.topic(),record.partition(),record.offset(),outcome);
                        } catch (org.springframework.dao.DataAccessException | org.springframework.transaction.TransactionException exception) {
                            // max.poll.records=1 prevents committing a later record past this failure.
                            client.seek(partition,record.offset());
                            LOG.warn("Users event deferred: local transaction unavailable");
                            pause();
                        }
                    }
                }
            } catch (WakeupException exception) {
                if (running) LOG.warn("Users consumer interrupted; reconnecting");
            } catch (RuntimeException exception) {
                if (running) LOG.warn("Users consumer disconnected; retrying without advancing offsets");
            } finally {
                consumer = null;
                if (client != null) {
                    try { client.close(org.apache.kafka.clients.consumer.CloseOptions.timeout(Duration.ofSeconds(5))); }
                    catch (RuntimeException exception) { LOG.warn("Users consumer closed without confirmed offsets; inbox will handle replay"); }
                }
            }
            if (running) pause();
        }
    }
    private void pause() {
        try { Thread.sleep(1000); }
        catch (InterruptedException exception) { Thread.currentThread().interrupt(); running = false; }
    }
    @Override public synchronized void stop() {
        running = false;
        var active = consumer;
        if (active != null) active.wakeup();
        if (thread != null) {
            try { thread.join(20000); }
            catch (InterruptedException exception) { Thread.currentThread().interrupt(); }
        }
    }
    @Override public int getPhase() { return Integer.MAX_VALUE-100; }
    @Override public boolean isRunning() { return running; }
}
