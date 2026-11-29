# Entrega de Notificaciones para integrar

Actualizado el 29 de noviembre de 2026. Esta entrega permite desarrollar contra un servicio
gRPC y una base PostgreSQL reales sin esperar al productor de Transacciones.
BFF y frontend ya consumen las cinco operaciones con una sesión de Usuarios.
Kafka ya conecta los eventos de Usuarios; las observaciones financieras siguen pendientes.

Avance de Usuarios: su outbox ya se publica en Kafka y fue probada con broker
detenido/reiniciado. Este servicio ya la consume con inbox y proyección de
preferencias/defaults. Ver [CONSUMO_USUARIOS](CONSUMO_USUARIOS.md) para detalles,
configuración y pruebas de recuperación con Kafka real.

## Implementado

- Evaluación de PRESUPUESTO_UMBRAL, VENCIMIENTO_PROXIMO y PAGO_VENCIDO según RN-11.
- ListNotifications, GetUnreadCount, MarkNotificationRead, ListNotificationRules
  y UpdateNotificationRule en el [contrato gRPC](../proto/billetera/notificaciones/v1/notificaciones.proto).
- PostgreSQL: reglas_alerta y notificaciones. Flyway crea y valida su historial
  con V1__notifications.sql; no editar una migración que ya se aplicó.
- Bandeja por propietario, orden creada_en DESC/id DESC, tamaño 20/default y
  máximo 100. Cursor versionado vinculado a propietario y filtro unreadOnly.
- Primera lectura conservada mediante COALESCE; ID ajeno e inexistente devuelven
  el mismo NOT_FOUND. Conteo solo de avisos propios no leídos.
- Defaults virtuales activos: 80 %, 3 días y pago vencido. Versión 0 hasta la
  primera edición; esa edición persiste versión 1 aunque coincida con el default.
  No-op posteriores conservan versión/fecha. Edición concurrente devuelve ABORTED.
- Clave semántica única por propietario: presupuesto/recurso/mes/umbral o
  compromiso/recurso/tipo/vencimiento. Repetir un ejemplo no duplica su aviso.
- Transacción y bloqueo por propietario para cambios de reglas y evaluación.
- TLS mutuo obligatorio y autorización de la URI SAN del BFF.
- Cargador JSON de ejemplos explícito, separado del servidor normal.

## Prueba recomendada

Requiere Docker Desktop (Linux), PowerShell y OpenSSL (también sirve el de Git
for Windows). Desde este repositorio:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/test-docker.ps1
```

Compila y ejecuta en Java 17. Levanta PostgreSQL 17 aislado en puerto local 55433,
genera credenciales/certificados temporales, crea esquemas de prueba con UUID y
elimina esos esquemas y el contenedor al terminar. No modifica datos de Usuarios.
No ejecutar simultáneamente los scripts de prueba porque comparten ese puerto.
Informes JUnit en target/docker-reports.

En redes con inspección HTTPS, Java puede necesitar la CA pública que ya confía
el sistema. El script acepta -BuildCaFile /ruta/ca.crt y la pasa como secreto
BuildKit maven_ca. Esa confianza se añade únicamente al builder y a la imagen de
pruebas; la imagen final del servicio no hereda ese almacén. No desactivar TLS.
En esta máquina se usó la CA pública local de Avast, que no se versiona ni se
requiere en equipos sin esa inspección. Para construir el servicio en esa red:

```powershell
docker --context desktop-linux build --secret id=maven_ca,src=/ruta/ca.crt -t billetera-ms-notificaciones:local .
docker --context desktop-linux compose -f compose.dev.yaml up -d --no-build
```

El servidor valida mTLS con la CA del servicio, independiente de esa CA de build.

Las pruebas cubren los 34 escenarios RN-11, lectura real de JSON, persistencia,
deduplicación, aislamiento entre propietarios, paginación, filtros, primera
lectura, defaults/no-op, conflicto concurrente, migración/reinicio y operaciones
gRPC con certificados aceptados y rechazados. No prueban entrega Kafka ni GraphQL.

Validación realizada: cinco métodos JUnit, cero fallos y cero omisiones en Docker
Java 17 con PostgreSQL 17.12 (incluyen los 34 escenarios del núcleo). Se comprobó
además la imagen final ejecutada sin root: carga de ambos JSON y las cinco RPC
desde un cliente Node grpc-js con mTLS, persistencia y permanencia del servidor.
La extensión SDL GraphQL se validó junto al esquema actual del BFF. Además,
se verificó el recorrido navegador → BFF → Notificaciones con dos cuentas,
persistencia de reglas/lectura, aislamiento y cambio de cuenta. Los contenedores
temporales de verificación se detuvieron y eliminaron al terminar.

Alternativas: scripts/test-examples.ps1 solo necesita JDK 17+ y prueba el núcleo;
mvn verify ejecuta JUnit y omite integración si no existe TEST_POSTGRES_URL.
scripts/test.ps1 ejecuta integración nativa con PostgreSQL Docker. En esta máquina
la prueba TLS nativa dio UNAVAILABLE; usar la ruta Docker y no desactivar TLS.
Para Maven en Windows se utiliza el almacén de confianza Windows-ROOT, sin
desactivar la verificación de certificados.

## Levantar un servicio local independiente

```powershell
Copy-Item .env.example .env
# Editar POSTGRES_PASSWORD en .env antes de iniciar.
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/dev-certs.ps1
docker --context desktop-linux compose -f compose.dev.yaml up -d --build
```

gRPC: localhost:50053. PostgreSQL: 127.0.0.1:55432. El volumen notification-data
conserva datos al detener con compose down. Los certificados duran siete días.
Las claves de .local-certs y el archivo .env están excluidos de Git.
El script de certificados no sobreescribe una CA existente.

La aplicación permanece levantada y aplica migraciones al arrancar; falla si no
puede conectar a PostgreSQL o cargar certificados. No hay modo de servidor sin TLS.
Para detener, usar docker --context desktop-linux compose -f compose.dev.yaml down.

## Cargar ejemplos a PostgreSQL

Solo contra esta base de desarrollo. Los ejemplos usan el propietario ficticio
11111111-1111-4111-8111-111111111111; no crean una cuenta en Usuarios.
Ejecutar desde este repositorio con la base ya levantada:

```powershell
docker --context desktop-linux compose -f compose.dev.yaml run --rm --no-deps --volume "${PWD}/contracts/events/examples:/examples:ro" ms-notificaciones --examples.file=/examples/presupuesto-observado.json --examples.now=2026-11-28T15:01:00Z
docker --context desktop-linux compose -f compose.dev.yaml run --rm --no-deps --volume "${PWD}/contracts/events/examples:/examples:ro" ms-notificaciones --examples.file=/examples/compromiso-observado.json --examples.now=2026-11-28T15:01:00Z
```

Cada comando inicia un proceso que importa, informa inserted y termina; no abre
gRPC. En una base nueva y con reglas por defecto, cada archivo inserta un aviso;
repetirlo inserta cero. El servidor normal nunca carga ejemplos automáticamente.
La hora fija pertenece exclusivamente a esta demostración. La prueba de arranque
también verifica el cargador y la persistencia al reiniciar.

## Cómo conectarlo al BFF

Usar la misma fuente .proto, copiada en billetera-bff-graphql/proto. La extensión
GraphQL de ese repositorio ya tiene gateway y resolvers implementados.
Ver [arranque conjunto y pruebas](../../billetera-bff-graphql/docs/INTEGRACION_LOCAL.md).

1. BFF valida la sesión real mediante Usuarios. No recibir usuarioId del navegador.
2. Abrir canal mTLS hacia ms-notificaciones:50053 con la CA que firma el servidor
   y certificado de cliente con URI SAN exacta spiffe://billetera/bff-graphql.
3. Notificaciones debe confiar en la CA que firma ese cliente. El compose de este
   repositorio genera una CA independiente: al unirlo al stack existente, montar
   certificados compatibles o configurar un paquete de CAs apropiado. No copiar
   claves privadas a documentación ni desactivar la validación TLS.
4. Cada RPC incluye x-user-id (UUID validado por Usuarios) y x-correlation-id (UUID
   generado por el BFF). No reenviar encabezados de identidad del navegador.
5. Decodificar int64 como cadena. expectedVersion admite "0". Traducir
   INVALID_ARGUMENT/BAD_USER_INPUT, NOT_FOUND/NOT_FOUND, ABORTED/CONFLICT,
   PERMISSION_DENIED/FORBIDDEN, UNAUTHENTICATED y UNAVAILABLE sin filtrar SQL.
6. ListNotifications acepta page_size, cursor y unread_only. MarkNotificationRead
   acepta notification_id. Consultas de reglas y conteo usan Empty. Los oneof de
   edición deben corresponder al tipo: budget, upcoming u overdue vacío.

El usuario ficticio de los fixtures solo sirve para pruebas de servicio con un
cliente autorizado. Para una demostración real desde frontend, crear una cuenta
normal y adaptar los IDs/fechas de una copia local de los fixtures. No suplantar
su identidad en el BFF ni añadir una ruta pública para importar ejemplos.

Para el entorno conjunto, scripts/seed-examples.ps1 -UserId UUID-de-cuenta-de-prueba
adapta ambos JSON y los importa con el Compose de Usuarios. Las fechas y el reloj
son fijos e históricos. No usar con cuentas de producción. Repetir con las mismas
reglas conserva unicidad; editar las reglas puede cambiar qué candidatos se generan.

## Kafka: Usuarios conectado y finanzas pendientes

NotificationStore.evaluateAndSave carga las reglas actuales, evalúa y guarda en
una transacción local. Puede participar en una transacción Spring exterior con
el mismo DataSourceTransactionManager (propagación REQUIRED).

El consumidor de Usuarios ya valida el contrato, guarda inbox, crea defaults
ausentes y conserva la mayor versión de preferencias. V2 agrega eventos_procesados,
preferencias_observadas y eventos_rechazados. Confirma offsets después del commit.
El consumidor financiero pendiente deberá añadir la proyección de revisiones y
estado, descartar observaciones antiguas e invocar evaluateAndSave con reloj real.
No tratar ExampleLoader como consumidor: ignora orden de revisiones y usa una
hora explícita para demostración. La unicidad de avisos no reemplaza un inbox.

Faltan observaciones financieras, recuperación/replay de su proyección y renovación
al cambiar reglas o cruzar día/mes. La recuperación y aislamiento de eventos de
Usuarios ya se probaron. No hay acceso directo a otras bases ni llamadas
Notificaciones → Usuarios/Transacciones.

Pendiente externo: acordar con Transacciones el esquema, versiones, invalidaciones,
vigencia y periodicidad descritos en [CONTRATO_MINIMO](CONTRATO_MINIMO.md), integrar
productor/consumidor. GraphQL/frontend ya están conectados para bandeja y reglas.
El consentimiento IA sigue pendiente.
