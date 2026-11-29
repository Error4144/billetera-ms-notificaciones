# Contrato mínimo de Notificaciones y eventos

Contrato de trabajo del 28 de noviembre de 2026 para el encargo 13-C. Las cinco
operaciones gRPC y sus tablas locales están implementadas. Las observaciones
financieras siguen siendo propuestas que se revisarán con Transacciones antes
de implementar su consumo real. Ver [entrega y pendientes](ENTREGA_EQUIPO.md).

El núcleo RN-11 ya tiene [ejemplos ejecutables y una guía de conexión](EJEMPLOS_Y_CONEXIONES.md).
Ya procesa eventos reales de Usuarios. Las observaciones financieras siguen pendientes.

## Base de la documentación del compañero

- RF-12 y CU-N01/N02/N03: reglas, evaluación, bandeja propia y primera lectura.
- RN-11: tres reglas activas por defecto, deduplicación y referencias históricas.
- ADR-04/Topología: observaciones por Kafka; no hay llamadas directas desde
  Notificaciones hacia Usuarios o Transacciones ni acceso a sus bases.
- DOMAIN_EVENTS: sobre común, outbox del productor, entrega al menos una vez,
  inbox transaccional del consumidor y deduplicación por significado de alerta.

El frontend muestra avisos demo adicionales y los documentos contienen nombres
alternativos de eventos. Esa demo no amplía automáticamente este contrato.

## Alcance de la primera entrega

| Regla | Default y validación | Condición |
| --- | --- | --- |
| PRESUPUESTO_UMBRAL | Activa, 80 %, entero 1..100 | Mes corriente local; consumo alcanza o supera límite por porcentaje. |
| VENCIMIENTO_PROXIMO | Activa, 3 días, entero 0..30 | Cobro o pago PENDIENTE; desde hoy hasta vencimiento inclusive. |
| PAGO_VENCIDO | Activa, sin parámetro | PAGO PENDIENTE; hoy es posterior al vencimiento. |

No se incluyen correo/push, avisos de bienvenida, metas, salud financiera ni riesgo
de caja. Tampoco se añade aquí consentimiento IA. Una regla puede desactivarse.
Los avisos emitidos conservan su referencia histórica aunque el recurso cambie.

## Propuesta de operaciones síncronas

Fuente Protobuf: [notificaciones.proto](../proto/billetera/notificaciones/v1/notificaciones.proto).
La extensión GraphQL candidata se versiona en el BFF:
[notificaciones.graphql](../../billetera-bff-graphql/contracts/notificaciones.graphql).

| gRPC | GraphQL propuesto | Resultado |
| --- | --- | --- |
| ListNotifications | notifications(pageSize, cursor, unreadOnly) | Página de avisos del propietario autenticado. |
| GetUnreadCount | unreadNotificationCount | Conteo propio no negativo, cadena decimal exacta en GraphQL. |
| MarkNotificationRead | markNotificationRead(id) | Conserva la primera fecha de lectura en reintentos. |
| ListNotificationRules | notificationRules | Las tres reglas efectivas, incluso si el alta Kafka llega con retraso. |
| UpdateNotificationRule | updateNotificationRule(input) | Regla validada y versión persistida. |

Listar usa orden created_at DESC, id DESC, tamaño 20 por defecto y rango 1..100.
El cursor es opaco, versionado y ligado al filtro unreadOnly. Un cursor inválido
se rechaza; nunca otorga identidad. La página se calcula con el estado de la base
en esa consulta, sin prometer una instantánea que dure entre distintas páginas.

ReadAt ausente significa no leída. Cada aviso tiene exactamente una referencia:
presupuesto/mes/umbral, o compromiso/vencimiento/tipo. No contiene títulos de texto
libre procedentes de otro servicio ni URLs arbitrarias. La interfaz puede generar
etiquetas por tipo y enlaces internos usando la referencia.

Versiones gRPC int64 se decodifican como cadenas en TypeScript y GraphQL. La
versión 0 identifica un default efectivo todavía no persistido. Primera edición
con expectedVersion=0 crea una regla explícita con versión 1, aunque coincida con
el default; posteriores no-op conservan versión y fecha. Si ya existe una fila,
la versión esperada debe coincidir. Una edición efectiva aumenta la versión.

El procesamiento de UsuarioRegistrado puede insertar defaults con versión 1 si
faltan, pero nunca sobreescribe personalizaciones. Si la inserción compite con
una edición basada en versión 0, una sola escritura gana y la otra devuelve
conflicto o conserva la fila, según corresponda al comando o al consumidor.

Solo presupuesto acepta warningPercentage; solo vencimiento próximo acepta
daysAhead. Pago vencido no acepta ninguno. Rechazar parámetros ajenos al tipo,
UNSPECIFIED, porcentajes/fracciones inválidos y versiones negativas. El BFF debe
admitir expectedVersion="0" para defaults; no reutilizar sin adaptación el helper
decimal de Usuarios que exige valores positivos.

## Identidad y errores

Propuesta: BFF valida la sesión en Usuarios en cada solicitud pública. Luego llama
a Notificaciones con TLS mutuo y URI SAN spiffe://billetera/bff-graphql, enviando
x-user-id (UUID derivado de ValidateSession) y x-correlation-id (UUID del servidor).
El BFF construye esos metadatos; ignora encabezados o argumentos de identidad del
navegador. No reenvía el token a Kafka ni consulta bases ajenas.

Notificaciones verifica el certificado y la identidad del BFF, valida los metadatos
y filtra toda consulta/escritura por ese propietario. Se trata de delegación de
identidad desde un BFF autorizado, no de confiar en cualquier x-user-id recibido.
No se añade una llamada Notificaciones → Usuarios para validar sesiones, porque
esa conexión está fuera de la topología. Acordar las rutas de CA/certificados al
implementar. Las APIs no reciben usuarioId como argumento público.

| gRPC | GraphQL | Caso |
| --- | --- | --- |
| UNAUTHENTICATED | UNAUTHENTICATED | Sesión ausente/vencida en BFF o llamante sin autenticación. |
| PERMISSION_DENIED | FORBIDDEN | Servicio autenticado sin permiso o contexto delegado inválido. |
| INVALID_ARGUMENT | BAD_USER_INPUT | Regla, parámetro, ID, cursor o tamaño inválido. |
| NOT_FOUND | NOT_FOUND | Aviso inexistente o de otro propietario, sin distinguirlos. |
| ABORTED | CONFLICT | Versión de regla antigua o creación concurrente. |
| UNAVAILABLE / DEADLINE_EXCEEDED | SERVICE_UNAVAILABLE | Dependencia indisponible o plazo agotado. |
| INTERNAL | INTERNAL_SERVER_ERROR | Error seguro sin SQL ni datos privados. |

El BFF ya tiene resolvers de notificaciones, traducción NOT_FOUND y gateway mTLS.
El frontend consume bandeja y reglas con sesión real; los avisos de ejemplo se
cargan explícitamente. El consumidor de Usuarios ya está conectado a Kafka;
el productor/consumidor de observaciones financieras sigue pendiente.

## Eventos: nombres y datos mínimos

Se propone conservar el catálogo base en español, que ya coincide con la outbox
de Usuarios, y no publicar duplicados con los nombres alternativos user.* o finance.*.
Esto es una propuesta de unificación, pendiente de confirmación si otro compañero
ya publica esos nombres. Los hechos financieros existentes se conservan como hechos;
no se convierten por sí solos en alertas.

| Tópico propuesto | Productor | Consumidores | Tipos relevantes |
| --- | --- | --- | --- |
| billetera.usuarios.eventos.v1 | Usuarios | Transacciones, Notificaciones | UsuarioRegistrado y PreferenciasActualizadas. |
| billetera.finanzas.eventos.v1 | Transacciones | Notificaciones | Hechos del catálogo y la nueva observación propuesta. |

Clave de partición: usuarioId. Sobre JSON: eventoId, tipo, versionEsquema=1,
ocurridoEn UTC, usuarioId, agregadoTipo, agregadoId, correlacionId y datos.
No publicar correo, nombre, contraseñas, tokens ni texto financiero libre.
Tolerar nuevos campos opcionales compatibles; cambios incompatibles requieren
otra versión. Los esquemas validan estructura; las igualdades entre IDs, límites
int64 de cadenas y las relaciones entre fechas necesitan validación semántica.

- UsuarioRegistrado, agregado Usuario y agregadoId=usuarioId: datos {}.
  Solo inicializa reglas ausentes; no genera un aviso de bienvenida inventado.
- PreferenciasActualizadas: versionPreferencias decimal y zonaHorariaCambio booleano.
  No contiene la zona ni datos financieros. El consumidor puede conservar la máxima
  versión conocida e invalidar observaciones antiguas; no puede reconstruir una
  zona horaria a partir del booleano.

El [esquema de Usuarios](../../billetera-ms-usuarios/contracts/events/usuarios.v1.schema.json)
documenta esos dos eventos. El publicador de Usuarios ya implementa el mapeo de nombres snake_case
de outbox a camelCase del sobre, conserva eventoId/correlacionId y marca publicación
solo tras confirmación de Kafka. Login y logout no generan estos eventos de dominio.

## Observación financiera propuesta para coordinar

Nuevo tipo candidato: ObservacionAlertaActualizada en el tópico financiero. No
está emitido ni implementado en Transacciones. Es una observación de datos, no
un mandato de crear una notificación. Notificaciones mantiene la autoridad de reglas.

Datos comunes: versionObservacion decimal estrictamente creciente por usuario y
recurso (por mes para presupuestos), versionPreferencias, zonaHoraria, fechaLocal,
observadaEn y validaHasta. agregadoId identifica el presupuesto o compromiso.

- Presupuesto: periodo, vigente, moneda CLP, limite y consumo como cadenas exactas.
  consumo puede necesitar rango ampliado; Java debe comparar con BigInteger, no double.
  Para evitar redondeo, evaluar consumo*100 >= limite*umbral.
- Compromiso: versionRecurso (versión del agregado), tipo COBRO/PAGO, estado
  PENDIENTE/CONFIRMADO/CANCELADO y fechaVencimiento. La fecha puede ser pasada.
- Una transición que invalida un candidato también emite una observación:
  presupuesto no vigente, compromiso confirmado/cancelado o reprogramado.

Una observación caducada, de otro día local o con versión de preferencias anterior
a la conocida no origina alertas; la evaluación se difiere hasta datos renovados.
La versión más alta desplaza a las anteriores. Hechos terminales de compromiso
permiten invalidar una observación pendiente; no aceptar luego una observación
positiva con una versiónRecurso anterior o igual a un terminal conocido.

Conservar el último estado y las versiones aunque no haya alerta, para que un
reenvío o un evento atrasado no reactive un candidato descartado. Los avisos
históricos no se borran al invalidar candidatos.

El [esquema de observación](../contracts/events/observacion-alerta.v1.schema.json)
es candidato. Las fuentes originales aún no definen este contrato completo.

## Qué debe confirmar Transacciones antes de congelarlo

1. Nombre y esquema ya utilizados, si existen; después unificar sin doble publicación.
2. Capacidad de producir snapshots de presupuesto y compromiso con propietario,
   moneda, zona, versión de preferencias y revisión monotónica de observación.
3. Emisión en altas, cambios, anulación/reclasificación, confirmación y cancelación,
   además de actualización periódica y al cambiar de día/mes aunque no haya escrituras.
4. Intervalo de reconciliación, vigencia máxima, tolerancia de reloj y recuperación
   tras cortes. Una cadencia horaria aparece como propuesta en la documentación,
   pero no se toma como requisito aprobado ni se fija aquí un número distinto.
5. Renovación ante cambio de regla: como la topología no permite una consulta
   Notificaciones → Transacciones, se propone evaluar en Notificaciones datos
   completos ya frescos o esperar el siguiente snapshot periódico si están caducados.
6. Qué garantías de retención/replay, orden y bootstrap permiten reconstruir estados.

Límite que debe aceptarse explícitamente: si una confirmación aún no llegó por
Kafka, Notificaciones no puede conocerla. El contrato evita duplicados y descarta
terminales conocidos, pero no promete atomicidad global con una escritura remota.
Un aviso puede quedar como histórico basado en la última observación disponible.
La vigencia debe ser visible y el enlace al recurso debe mostrar su estado actual.

## Persistencia y criterios de aceptación

Tablas previstas: reglas_alerta (única por propietario/tipo), notificaciones
(única por propietario/clave semántica), eventos_procesados (consumidor/eventoId),
observaciones_alerta (último estado/revisión) y versión mínima de preferencias
conocida por usuario. No hay FKs hacia las bases de Usuarios o Transacciones.

Estado actual: V1 implementa reglas_alerta y notificaciones. V2 implementa
eventos_procesados, preferencias_observadas y eventos_rechazados para Usuarios.
La proyección de observaciones/revisiones financieras sigue pendiente.

Clave de aviso de presupuesto: propietario, PRESUPUESTO_UMBRAL, presupuesto, mes y
umbral. De compromiso: propietario, tipo de alerta, compromiso y vencimiento.
Cambiar la regla y volver al mismo valor no permite emitir otra vez la misma clave.

El consumidor guarda inbox y sus efectos en una transacción local y confirma el
offset después del commit. Los eventos duplicados se reconocen; datos inválidos
se aíslan de forma durable antes de avanzar. Los fallos transitorios se reintentan.

Antes de cerrar implementación: probar límites 1/100 %, 0/30 días, día de
vencimiento y día posterior, mes local, no-op, conflicto de regla, evento duplicado,
orden inverso, observación caducada y terminal, primera lectura conservada,
paginación, ID ajeno indistinguible y Kafka caído. Registrar por separado lo probado
con fixtures de contrato y lo que realmente se integre con el productor financiero.
