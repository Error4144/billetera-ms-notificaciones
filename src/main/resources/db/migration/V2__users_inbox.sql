CREATE TABLE eventos_procesados (
 consumidor varchar(64) NOT NULL,
 evento_id uuid NOT NULL,
 usuario_id uuid NOT NULL,
 tipo varchar(32) NOT NULL CHECK (tipo IN ('UsuarioRegistrado','PreferenciasActualizadas')),
 huella_semantica char(64) NOT NULL,
 topico varchar(249) NOT NULL,
 particion integer NOT NULL CHECK (particion >= 0),
 posicion bigint NOT NULL CHECK (posicion >= 0),
 procesado_en timestamptz NOT NULL,
 PRIMARY KEY(consumidor,evento_id)
);
CREATE INDEX eventos_procesados_usuario ON eventos_procesados(usuario_id);

-- No user profile or actual timezone is copied: the event only carries a version and a flag.
CREATE TABLE preferencias_observadas (
 usuario_id uuid PRIMARY KEY,
 version_minima bigint NOT NULL CHECK (version_minima > 0),
 zona_horaria_cambio boolean NOT NULL,
 evento_id uuid NOT NULL,
 ocurrido_en timestamptz NOT NULL,
 actualizada_en timestamptz NOT NULL
);

-- Durable isolation before committing the Kafka offset. Never store the raw payload/key.
CREATE TABLE eventos_rechazados (
 consumidor varchar(64) NOT NULL,
 topico varchar(249) NOT NULL,
 particion integer NOT NULL CHECK (particion >= 0),
 posicion bigint NOT NULL CHECK (posicion >= 0),
 payload_sha256 char(64) NOT NULL,
 clave_sha256 char(64) NOT NULL,
 motivo varchar(64) NOT NULL,
 rechazado_en timestamptz NOT NULL,
 PRIMARY KEY(consumidor,topico,particion,posicion)
);
