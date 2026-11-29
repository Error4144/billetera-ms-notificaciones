package local.billetera.notificaciones;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import local.billetera.notificaciones.domain.AlertEvaluator;
import local.billetera.notificaciones.v1.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import static local.billetera.notificaciones.UsersEventTest.*;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named="TEST_POSTGRES_URL",matches=".+")
class UsersEventProcessorTest {
    private String schema;
    private JdbcTemplate jdbc;
    private NotificationStore store;
    private UsersEventProcessor processor;
    private static final Instant NOW = Instant.parse("2026-11-28T15:01:00Z");
    @BeforeEach void setup() throws Exception {
        schema="inbox_"+UUID.randomUUID().toString().replace("-","");
        String url=System.getenv("TEST_POSTGRES_URL"), user=System.getenv("TEST_POSTGRES_USER"), password=System.getenv("TEST_POSTGRES_PASSWORD");
        try(var connection=DriverManager.getConnection(url,user,password);var statement=connection.createStatement()){statement.execute("CREATE SCHEMA "+schema);}
        var source=new DriverManagerDataSource(url+(url.contains("?")?"&":"?")+"currentSchema="+schema,user,password);
        Flyway.configure().dataSource(source).defaultSchema(schema).load().migrate();
        jdbc=new JdbcTemplate(source);
        var tx=new TransactionTemplate(new DataSourceTransactionManager(source));
        var clock=Clock.fixed(NOW,ZoneOffset.UTC);
        store=new NotificationStore(jdbc,tx,clock);
        processor=new UsersEventProcessor(jdbc,tx,store,clock,new MockEnvironment());
    }
    @AfterEach void cleanup() throws Exception {
        if(schema!=null)try(var connection=DriverManager.getConnection(System.getenv("TEST_POSTGRES_URL"),System.getenv("TEST_POSTGRES_USER"),System.getenv("TEST_POSTGRES_PASSWORD"));var statement=connection.createStatement()){statement.execute("DROP SCHEMA "+schema+" CASCADE");}
    }
    private ConsumerRecord<byte[],byte[]> record(UUID owner,UUID id,String type,long version,boolean changed,long offset){
        return new ConsumerRecord<>(TOPIC,0,offset,bytes(owner.toString()),bytes(event(owner,id,type,version,changed)));
    }
    private long count(String table){return jdbc.queryForObject("SELECT count(*) FROM "+table,Long.class);}
    @Test void registrationPreservesCustomRuleAndDuplicatesDoNothing(){
        UUID owner=UUID.randomUUID();
        var custom=store.updateRule(owner,UpdateNotificationRuleRequest.newBuilder().setType(NotificationType.PRESUPUESTO_UMBRAL)
                .setEnabled(false).setBudget(BudgetRuleParameters.newBuilder().setWarningPercentage(35)).build());
        var event=record(owner,UUID.randomUUID(),"UsuarioRegistrado",1,false,0);
        assertEquals(UsersEventProcessor.Outcome.APPLIED,processor.process(event));
        assertEquals(custom,store.getRule(owner,NotificationType.PRESUPUESTO_UMBRAL));
        assertEquals(3,count("reglas_alerta"));assertEquals(1,store.observedPreferencesVersion(owner));
        assertEquals(UsersEventProcessor.Outcome.DUPLICATE,processor.process(event));
        assertEquals(1,count("eventos_procesados"));assertEquals(0,count("notificaciones"));
    }
    @Test void latestPreferenceVersionSurvivesOutOfOrderAndLateRegistration(){
        UUID owner=UUID.randomUUID();
        processor.process(record(owner,UUID.randomUUID(),"PreferenciasActualizadas",5,true,0));
        processor.process(record(owner,UUID.randomUUID(),"PreferenciasActualizadas",3,false,1));
        processor.process(record(owner,UUID.randomUUID(),"UsuarioRegistrado",1,false,2));
        processor.process(record(owner,UUID.randomUUID(),"PreferenciasActualizadas",5,false,3));
        assertEquals(5,store.observedPreferencesVersion(owner));
        assertEquals(true,jdbc.queryForObject("SELECT zona_horaria_cambio FROM preferencias_observadas",Boolean.class));
        assertEquals(4,count("eventos_procesados"));assertEquals(3,count("reglas_alerta"));
    }
    @Test void failedLocalEffectRollsBackInboxAndReplayCompletes(){
        jdbc.execute("CREATE FUNCTION reject_rule() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'simulated local failure'; END $$");
        jdbc.execute("CREATE TRIGGER reject_rule BEFORE INSERT ON reglas_alerta FOR EACH ROW EXECUTE FUNCTION reject_rule()");
        var event=record(UUID.randomUUID(),UUID.randomUUID(),"UsuarioRegistrado",1,false,0);
        assertThrows(org.springframework.dao.DataAccessException.class,()->processor.process(event));
        assertEquals(0,count("eventos_procesados"));assertEquals(0,count("preferencias_observadas"));
        jdbc.execute("DROP TRIGGER reject_rule ON reglas_alerta");
        assertEquals(UsersEventProcessor.Outcome.APPLIED,processor.process(event));
        assertEquals(1,count("eventos_procesados"));assertEquals(3,count("reglas_alerta"));
    }
    @Test void invalidAndConflictingEventsAreIsolatedWithoutRawPrivateData(){
        UUID owner=UUID.randomUUID(),id=UUID.randomUUID();
        var valid=record(owner,id,"UsuarioRegistrado",1,false,0);processor.process(valid);
        var conflict=record(UUID.randomUUID(),id,"UsuarioRegistrado",1,false,1);
        assertEquals(UsersEventProcessor.Outcome.REJECTED,processor.process(conflict));
        var invalid=new ConsumerRecord<byte[],byte[]>(TOPIC,0,2,bytes(owner.toString()),bytes("invalid secret@example.test"));
        assertEquals(UsersEventProcessor.Outcome.REJECTED,processor.process(invalid));
        processor.process(invalid);
        assertEquals(2,count("eventos_rechazados"));assertEquals(1,count("eventos_procesados"));assertEquals(3,count("reglas_alerta"));
        String stored=jdbc.queryForObject("SELECT string_agg(row_to_json(r)::text,',') FROM eventos_rechazados r",String.class);
        assertFalse(stored.contains("secret@example.test"));assertFalse(stored.contains("invalid secret"));
    }
    @Test void concurrentReplayHasOneInboxAndOneSetOfDefaults() throws Exception {
        var event=record(UUID.randomUUID(),UUID.randomUUID(),"UsuarioRegistrado",1,false,0);
        var executor=Executors.newFixedThreadPool(2);
        try{
            java.util.concurrent.Callable<UsersEventProcessor.Outcome> call=()->processor.process(event);
            var results=executor.invokeAll(List.of(call,call));
            assertEquals(Set.of(UsersEventProcessor.Outcome.APPLIED,UsersEventProcessor.Outcome.DUPLICATE),Set.of(results.get(0).get(),results.get(1).get()));
            assertEquals(1,count("eventos_procesados"));assertEquals(3,count("reglas_alerta"));
        }finally{executor.shutdownNow();}
    }
    @Test void observedPreferenceVersionBlocksStaleEvaluationAndPreservesHistory() throws Exception {
        var original=(AlertEvaluator.Budget)ExampleLoader.parse(Path.of("contracts/events/examples/presupuesto-observado.json"));
        assertEquals(1,store.evaluateAndSave(original,NOW,0));
        processor.process(record(original.context().userId(),UUID.randomUUID(),"PreferenciasActualizadas",3,true,0));
        var old=original.context();UUID resource=UUID.randomUUID();
        var stale=new AlertEvaluator.Context(old.userId(),resource,2,old.zone(),old.localDate(),old.observedAt(),old.validUntil());
        assertEquals(0,store.evaluateAndSave(new AlertEvaluator.Budget(stale,original.period(),true,original.limit(),original.spent()),NOW,0));
        var fresh=new AlertEvaluator.Context(old.userId(),resource,3,old.zone(),old.localDate(),old.observedAt(),old.validUntil());
        assertEquals(1,store.evaluateAndSave(new AlertEvaluator.Budget(fresh,original.period(),true,original.limit(),original.spent()),NOW,0));
        assertEquals(2,count("notificaciones"));
    }
}
