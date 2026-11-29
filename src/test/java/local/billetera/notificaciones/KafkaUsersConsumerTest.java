package local.billetera.notificaciones;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import local.billetera.notificaciones.v1.*;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.support.TransactionTemplate;
import static local.billetera.notificaciones.UsersEventTest.*;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named="TEST_KAFKA_BROKERS",matches=".+")
class KafkaUsersConsumerTest {
    private static void await(String message,BooleanSupplier condition) throws InterruptedException {
        long deadline=System.nanoTime()+Duration.ofSeconds(40).toNanos();
        while(System.nanoTime()<deadline){if(condition.getAsBoolean())return;Thread.sleep(100);}
        fail(message);
    }
    private static long offset(Admin admin,String group,TopicPartition partition) throws Exception {
        var offsets=admin.listConsumerGroupOffsets(Map.of(group,new ListConsumerGroupOffsetsSpec()))
                .partitionsToOffsetAndMetadata(group).get(10,TimeUnit.SECONDS);
        var value=offsets.get(partition);return value==null?0:value.offset();
    }
    private static void signal(String directory,String request,String response) throws Exception {
        Files.writeString(Path.of(directory,request),"ready");
        long deadline=System.nanoTime()+Duration.ofSeconds(90).toNanos();
        while(System.nanoTime()<deadline){if(Files.exists(Path.of(directory,response)))return;Thread.sleep(200);}
        fail("Orchestrator did not respond: "+response);
    }
    @Test void realBrokerOffsetRollbackRejectionReplayAndRestart() throws Exception {
        String url=System.getenv("TEST_POSTGRES_URL"),user=System.getenv("TEST_POSTGRES_USER"),password=System.getenv("TEST_POSTGRES_PASSWORD");
        String brokers=System.getenv("TEST_KAFKA_BROKERS");
        String suffix=UUID.randomUUID().toString().replace("-","");
        String schema="consumer_"+suffix,topic="usuarios-inbox-"+suffix,group="inbox-test-"+suffix;
        try(var connection=DriverManager.getConnection(url,user,password);var statement=connection.createStatement()){statement.execute("CREATE SCHEMA "+schema);}
        var source=new DriverManagerDataSource(url+(url.contains("?")?"&":"?")+"currentSchema="+schema,user,password);
        Flyway.configure().dataSource(source).defaultSchema(schema).load().migrate();
        var jdbc=new JdbcTemplate(source);var tx=new TransactionTemplate(new DataSourceTransactionManager(source));
        var store=new NotificationStore(jdbc,tx,Clock.systemUTC());
        var environment=new MockEnvironment().withProperty("billetera.kafka.brokers",brokers)
                .withProperty("billetera.kafka.usuarios-topic",topic).withProperty("billetera.kafka.usuarios-group",group);
        var processor=new UsersEventProcessor(jdbc,tx,store,Clock.systemUTC(),environment);
        var worker=new KafkaUsersConsumer(processor,environment);
        Properties producerProperties=new Properties();
        producerProperties.put("bootstrap.servers",brokers);producerProperties.put("key.serializer",StringSerializer.class);
        producerProperties.put("value.serializer",ByteArraySerializer.class);producerProperties.put("acks","all");
        producerProperties.put("max.block.ms",10000);producerProperties.put("request.timeout.ms",5000);producerProperties.put("delivery.timeout.ms",10000);
        try(var admin=Admin.create(Map.of("bootstrap.servers",brokers));var producer=new KafkaProducer<String,byte[]>(producerProperties)){
            admin.createTopics(List.of(new NewTopic(topic,1,(short)1))).all().get(20,TimeUnit.SECONDS);
            UUID owner=UUID.randomUUID(),registrationId=UUID.randomUUID();String key=owner.toString();
            String registration=event(owner,registrationId,"UsuarioRegistrado",1,false);
            jdbc.execute("CREATE SEQUENCE effect_attempts");
            jdbc.execute("CREATE FUNCTION fail_effect() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM nextval('effect_attempts'); RAISE EXCEPTION 'local effect unavailable'; END $$");
            jdbc.execute("CREATE TRIGGER fail_effect BEFORE INSERT ON reglas_alerta FOR EACH ROW EXECUTE FUNCTION fail_effect()");
            worker.start();
            var first=producer.send(new ProducerRecord<>(topic,key,bytes(registration))).get(10,TimeUnit.SECONDS);
            await("Consumer did not attempt local transaction",()->Boolean.TRUE.equals(jdbc.queryForObject("SELECT is_called FROM effect_attempts",Boolean.class)));
            assertEquals(0L,jdbc.queryForObject("SELECT count(*) FROM eventos_procesados",Long.class));
            assertTrue(offset(admin,group,new TopicPartition(topic,0))<=first.offset(),"Offset advanced over rolled-back effects");
            jdbc.execute("DROP TRIGGER fail_effect ON reglas_alerta");
            await("Replay did not create defaults",()->store.observedPreferencesVersion(owner)==1);
            var customized=store.updateRule(owner,UpdateNotificationRuleRequest.newBuilder().setType(NotificationType.PRESUPUESTO_UMBRAL)
                    .setEnabled(false).setExpectedVersion(1).setBudget(BudgetRuleParameters.newBuilder().setWarningPercentage(35)).build());
            String newest=event(owner,UUID.randomUUID(),"PreferenciasActualizadas",5,true);
            producer.send(new ProducerRecord<>(topic,key,bytes(newest))).get(10,TimeUnit.SECONDS);
            producer.send(new ProducerRecord<>(topic,key,bytes(event(owner,UUID.randomUUID(),"PreferenciasActualizadas",3,false)))).get(10,TimeUnit.SECONDS);
            producer.send(new ProducerRecord<>(topic,key,bytes(newest))).get(10,TimeUnit.SECONDS);
            producer.send(new ProducerRecord<>(topic,key,bytes("invalid private@example.test"))).get(10,TimeUnit.SECONDS);
            var last=producer.send(new ProducerRecord<>(topic,key,bytes(event(owner,UUID.randomUUID(),"PreferenciasActualizadas",6,false)))).get(10,TimeUnit.SECONDS);
            await("Consumer blocked on duplicate or invalid record",()->store.observedPreferencesVersion(owner)==6);
            await("Valid event missing inbox",()->Long.valueOf(4).equals(jdbc.queryForObject("SELECT count(*) FROM eventos_procesados",Long.class)));
            assertEquals(1L,jdbc.queryForObject("SELECT count(*) FROM eventos_rechazados",Long.class));
            assertEquals(customized,store.getRule(owner,NotificationType.PRESUPUESTO_UMBRAL));
            assertEquals(0,store.unread(owner).getCount());
            long commitDeadline=System.nanoTime()+Duration.ofSeconds(20).toNanos();
            while(offset(admin,group,new TopicPartition(topic,0))<last.offset()+1&&System.nanoTime()<commitDeadline)Thread.sleep(100);
            assertTrue(offset(admin,group,new TopicPartition(topic,0))>=last.offset()+1);
            worker.stop();
            worker=new KafkaUsersConsumer(processor,environment);worker.start();
            producer.send(new ProducerRecord<>(topic,key,bytes(registration))).get(10,TimeUnit.SECONDS);
            producer.send(new ProducerRecord<>(topic,key,bytes(event(owner,UUID.randomUUID(),"PreferenciasActualizadas",2,false)))).get(10,TimeUnit.SECONDS);
            await("Consumer restart did not resume",()->Long.valueOf(5).equals(jdbc.queryForObject("SELECT count(*) FROM eventos_procesados",Long.class)));
            assertEquals(6,store.observedPreferencesVersion(owner));
            assertEquals(customized,store.getRule(owner,NotificationType.PRESUPUESTO_UMBRAL));
            String control=System.getenv("KAFKA_TEST_CONTROL_DIR");
            if(control!=null&&!control.isEmpty()){
                signal(control,"stop-broker","broker-down");
                assertEquals(3,store.rules(owner).getItemsCount()); // PostgreSQL operations remain available.
                signal(control,"start-broker","broker-up");
                producer.send(new ProducerRecord<>(topic,key,bytes(event(owner,UUID.randomUUID(),"PreferenciasActualizadas",7,true)))).get(10,TimeUnit.SECONDS);
                await("Consumer did not recover after broker restart",()->store.observedPreferencesVersion(owner)==7);
            }
            worker.stop();
            admin.deleteTopics(List.of(topic)).all().get(10,TimeUnit.SECONDS);
        }finally{
            worker.stop();
            try(var connection=DriverManager.getConnection(url,user,password);var statement=connection.createStatement()){statement.execute("DROP SCHEMA "+schema+" CASCADE");}
        }
    }
}
