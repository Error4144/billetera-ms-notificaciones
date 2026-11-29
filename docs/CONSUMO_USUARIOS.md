# Consumo de eventos de Usuarios

Implementado el 29 de noviembre de 2026. Notificaciones consume UsuarioRegistrado
y PreferenciasActualizadas desde billetera.usuarios.eventos.v1, con grupo
billetera.notificaciones.usuarios.v1. El consumidor usa el cliente Java Kafka
administrado por Spring Boot y su ciclo de vida se administra mediante Spring.
No realiza llamadas a Usuarios ni accede a su base de datos.

## Efectos locales

UsuarioRegistrado crea únicamente las reglas ausentes: activas, presupuesto
80 %, anticipación 3 días y pago vencido. Las filas nuevas tienen versión 1.
Si el usuario ya personalizó una regla, INSERT ON CONFLICT DO NOTHING conserva
su valor, versión y fecha. El evento no crea una notificación de bienvenida.
Antes de recibirlo, las consultas siguen ofreciendo defaults virtuales versión 0.
Si el alta compite con una edición basada en versión 0, esa edición puede recibir
CONFLICT; actualizar la consulta y volver a editar con la versión vigente.

PreferenciasActualizadas conserva la mayor versionPreferencias conocida por
usuario y el flag zonaHorariaCambio correspondiente a esa versión. Un evento
atrasado o de la misma versión no sustituye la proyección; un registro recibido
después tampoco la rebaja a 1. No se puede reconstruir la zona real ni otros
valores de preferencias con este evento: solo contiene la versión y el flag.

NotificationStore.evaluateAndSave consulta además esta versión persistida dentro
del bloqueo del propietario. Una observación financiera con preferencias antiguas
no genera un nuevo aviso, aunque el llamante le pase una versión mínima menor.
Los avisos históricos ya emitidos se conservan. Las observaciones financieras
todavía deben llegar por su contrato propio, pendiente con Transacciones.

## Tablas y atomicidad

La migración Flyway V2__users_inbox.sql añade:

| Tabla | Contenido |
| --- | --- |
| eventos_procesados | Inbox único por consumidor lógico/eventoId, propietario, tipo, huella semántica y referencia Kafka. |
| preferencias_observadas | Mayor versión por usuario, flag, evento fuente y fechas. |
| eventos_rechazados | Tópico/partición/offset, motivo y hashes de valor/clave; no copia contenido privado. |

El consumidor lógico del inbox es usuarios-v1, independiente del group.id de
despliegue. Inbox, defaults y proyección se guardan en una transacción PostgreSQL,
con el mismo bloqueo por propietario que usan los cambios de reglas/evaluación.
El offset Kafka se confirma después del commit local. Auto-commit está desactivado
y se procesa un registro por poll para no avanzar sobre otro que falló.

Si falla PostgreSQL, se revierte la transacción, se vuelve al mismo offset y se
reintenta. Si el commit local ocurrió pero falla la confirmación Kafka, el evento
puede volver a llegar: el inbox impide repetir efectos. Una huella de campos
semánticos normalizados permite duplicados con distinto orden JSON o formato UTC
equivalente. Reutilizar un eventoId con otro propietario/contenido se rechaza.
No se promete una transacción distribuida ni entrega exactamente una vez.

El reinicio de un consumidor usa los offsets de su grupo. Un grupo nuevo sin
offsets comienza en earliest; el inbox permite replay sin sobrescribir reglas.
El historial puede incluir UUID de antiguas cuentas de prueba: Kafka conserva
hechos publicados aunque una herramienta haya limpiado después esas cuentas.
No borrar el inbox ni cambiar grupo/tópico para resolver un fallo sin coordinar
el replay y la retención con el equipo.

## Validación y rechazos

Se validan UTF-8, límite 64 KiB, JSON completo sin claves duplicadas, UUID,
versionEsquema=1, tipo permitido, fechas UTC, agregado Usuario y correspondencia
clave Kafka/usuarioId/agregadoId. Versiones son cadenas decimales positivas int64;
zonaHorariaCambio debe ser booleano. Campos opcionales compatibles se ignoran.
No se aceptan tombstones ni mensajes con identidad inconsistente.

Un registro inválido se aísla de forma durable en eventos_rechazados antes de
confirmar su offset. Los demás registros pueden continuar. La tabla conserva
hashes y ubicación, no el JSON ni la clave original; recuperar el contenido para
revisión/replay requiere que siga disponible en Kafka o en la outbox productora.
La retención es una decisión operativa pendiente de coordinar; no hay reenvío
automático de rechazados ni un endpoint público para cargar eventos.

El Compose usa Kafka PLAINTEXT en la red interna local. La identidad se valida
en el sobre/clave y mediante la selección del tópico; no es una firma del
productor. ACL/SASL/TLS de un despliegue compartido se coordinan al preparar esa
infraestructura. Los logs de esta implementación registran ubicación y resultado,
sin imprimir JSON, correo, tokens ni detalles de excepciones con credenciales.

## Configuración y arranque

| Variable | Valor predeterminado |
| --- | --- |
| KAFKA_USUARIOS_ENABLED | true |
| KAFKA_BROKERS | kafka:9092 |
| KAFKA_USUARIOS_TOPIC | billetera.usuarios.eventos.v1 |
| KAFKA_USUARIOS_GROUP | billetera.notificaciones.usuarios.v1 |

El Compose conjunto de Usuarios ya configura estos valores. Compilar y recrear
ms-notificaciones aplica V2 antes de arrancar el consumidor. No editar V1 ni borrar
volúmenes. El broker y su tópico deben existir; no se crean desde el consumidor.
El servidor gRPC y PostgreSQL siguen disponibles si Kafka se interrumpe.
La salud gRPC no representa la conectividad del consumidor ni el retraso del grupo.

El Compose independiente de este repositorio desactiva el consumidor porque no
incluye Kafka. La importación CLI de ejemplos también desactiva gRPC y Kafka para
evitar efectos de transporte durante esa carga explícita.

## Pruebas reproducibles

Desde Notificaciones, con Docker Desktop, PowerShell y OpenSSL:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/test-docker.ps1 -WithKafka
```

Si la red inspecciona HTTPS, añadir -BuildCaFile /ruta/ca-publica.crt según la
[guía de entrega](ENTREGA_EQUIPO.md). El script usa PostgreSQL/Kafka de pruebas,
esquemas y tópicos con UUID; detiene/reinicia exclusivamente ese broker. No
ejecutarlo simultáneamente con el otro script de pruebas del mismo repositorio.
Los informes quedan en target/docker-reports; los logs de Kafka en
target/kafka-control/UUID/tests.log. Al terminar se elimina esa infraestructura.

Validación realizada: 13 métodos JUnit, cero fallos y cero omitidos, en Java 17,
PostgreSQL 17.12 y Kafka 4.3.2. Incluye los 34 escenarios RN-11 existentes, mTLS,
inbox concurrente, rollback local sin avanzar offset, duplicados, orden inverso,
registro tardío, colisión de IDs, rechazo durable, consumidor reiniciado y broker
detenido/reiniciado. Sin -WithKafka se omite únicamente el caso de broker real.

Con el entorno conjunto levantado, desde el BFF:

```powershell
node scripts/integration/test-users-notifications-events.mjs
node scripts/integration/test-notifications.mjs
```

El primero verifica GraphQL → Usuarios → outbox → Kafka → Notificaciones, defaults,
versión máxima y reglas personalizadas; publica ejemplos de replay/orden/error
para su cuenta temporal. El segundo verifica bandeja/reglas y aislamiento en
navegador escritorio/móvil con el consumidor activo. Ambos pasaron y limpian
sus filas de prueba; los eventos ya publicados permanecen en Kafka.

## Pendiente

Falta acordar e implementar ObservacionAlertaActualizada con Transacciones:
proyección de revisiones financieras/terminales, frescura, renovación y evaluación
periódica. Los eventos de Usuarios no contienen consumo, límites ni vencimientos,
por lo que esta etapa no demuestra alertas financieras originadas por Kafka.
El consentimiento IA sigue pendiente del trabajo del asistente.

Referencia: [API oficial KafkaConsumer](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html).
