# Ejemplos ejecutables y entrega para integración

Se implementó el núcleo RN-11 en Java 17, separado de Spring, Kafka y SQL.
El contrato financiero sigue siendo una propuesta a coordinar con Transacciones.

## Ejecutar

Desde este repositorio, con JDK 17 o superior:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/test-examples.ps1
```

Compila con --release 17 -Xlint:all -Werror y ejecuta 34 escenarios. No necesita
Maven, Docker, credenciales ni servicios. La política de ejecución se aplica solo
a ese proceso. Los compilados quedan en target, excluido de Git.

Código reutilizable: src/main/java/local/billetera/notificaciones/domain/AlertEvaluator.java.
Ejecutable: src/test/java/local/billetera/notificaciones/domain/AlertEvaluatorExamples.java.
Los mismos escenarios se ejecutan también desde Maven mediante EvaluationTest.
Para probar PostgreSQL y gRPC, usar scripts/test-docker.ps1 según la
[entrega al equipo](ENTREGA_EQUIPO.md).

## Casos para mostrar al equipo

Reloj fijo: 2026-11-28T15:01:00Z, zona America/Santiago, reglas por defecto activas.

| Entrada | Resultado |
| --- | --- |
| Presupuesto vigente de noviembre: límite 100000 CLP, consumo 80000 | PRESUPUESTO_UMBRAL, referencia noviembre/80 %. |
| Mismo presupuesto, consumo 79999 | Sin candidato. |
| Pago o cobro pendiente vence el 30 de noviembre | VENCIMIENTO_PROXIMO. |
| Pago pendiente venció el 27 de noviembre | PAGO_VENCIDO. |
| Cobro vencido, pago confirmado o cancelado | Sin candidato. |
| Observación caducada, de otro día local o con preferencias antiguas | Sin candidato; esperar renovación. |

Los casos positivos corresponden a los datos de los ejemplos JSON de
[presupuesto](../contracts/events/examples/presupuesto-observado.json) y
[compromiso](../contracts/events/examples/compromiso-observado.json). El ejecutable
construye equivalentes tipados en Java. Además, ExampleLoader ya lee esos JSON
y guarda candidatos en PostgreSQL usando un reloj explícito; ver la guía de entrega.
Ninguno de esos mecanismos publica en Kafka.
La vigencia de cinco minutos del ejemplo no constituye un acuerdo de TTL.

Se prueban además límites 1/100 % y 0/30 días, mes, presupuesto inactivo, reglas
desactivadas, enteros grandes exactos, medianoche local, parámetros inválidos y
claves semánticas estables separadas por propietario.

## Qué deberá conectar cada parte

1. Transacciones produce el sobre acordado, con revisiones, zona, preferencias,
   invalidaciones y renovación periódica. Confirmar los pendientes de
   [CONTRATO_MINIMO](CONTRATO_MINIMO.md). Los fixtures no se publican automáticamente.
2. El consumidor financiero pendiente validará JSON, UUID, versión, moneda CLP, rangos y fechas;
   transforma importes a BigInteger y fechas/zonas a java.time.
3. En una transacción PostgreSQL, reconoce eventoId duplicado y conserva la revisión
   mayor por recurso. Descarta versiones antiguas o invalidadas por terminales
   conocidos. Ese ordenamiento no está implementado en el evaluador.
4. El adaptador carga la mayor versión de preferencias conocida e invoca
   NotificationStore.evaluateAndSave(observation, serverInstant, knownPreferencesVersion).
   Este método ya carga reglas propias, llama internamente a
   AlertEvaluator.evaluate(observation, rules, serverInstant, knownPreferencesVersion).
   El reloj debe venir del servidor. Ya guarda candidatos con unicidad persistente
   por clave semántica. El consumidor pendiente debe envolver inbox, revisión y
   guardado en la misma transacción y confirmar offset después del commit.
5. Persistencia ya asigna ID y createdAt y mantiene readAt ausente hasta la primera
   lectura. El evaluador puro no escribe SQL ni envía avisos.
6. gRPC ya implementa las cinco operaciones, mTLS e identidad delegada.
   BFF y frontend ya las consumen sin insertar fixtures automáticamente.

## Qué sigue pendiente

Proyección de revisiones financieras, acuerdo y consumo de observaciones de
Transacciones. El inbox, proyección de preferencias y consumo de eventos de
Usuarios ya están implementados; ver [CONSUMO_USUARIOS](CONSUMO_USUARIOS.md).
Ya hay resolvers BFF, pantallas conectadas, migraciones, bandeja, deduplicación
semántica persistente, servidor gRPC y pruebas de aislamiento SQL/paginación.
Los ejemplos no demuestran entrega Kafka. El consentimiento IA sigue pendiente.
