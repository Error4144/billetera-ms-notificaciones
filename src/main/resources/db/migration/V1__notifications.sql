CREATE TABLE reglas_alerta (
 usuario_id uuid NOT NULL,
 tipo varchar(32) NOT NULL CHECK (tipo IN ('PRESUPUESTO_UMBRAL','VENCIMIENTO_PROXIMO','PAGO_VENCIDO')),
 activa boolean NOT NULL,
 parametro integer,
 version bigint NOT NULL CHECK (version > 0),
 actualizada_en timestamptz NOT NULL,
 PRIMARY KEY (usuario_id,tipo),
 CHECK ((tipo='PRESUPUESTO_UMBRAL' AND parametro BETWEEN 1 AND 100 AND parametro IS NOT NULL)
 OR (tipo='VENCIMIENTO_PROXIMO' AND parametro BETWEEN 0 AND 30 AND parametro IS NOT NULL)
 OR (tipo='PAGO_VENCIDO' AND parametro IS NULL))
);
CREATE TABLE notificaciones (
 id uuid PRIMARY KEY,
 usuario_id uuid NOT NULL,
 recurso_id uuid NOT NULL,
 tipo varchar(32) NOT NULL CHECK (tipo IN ('PRESUPUESTO_UMBRAL','VENCIMIENTO_PROXIMO','PAGO_VENCIDO')),
 clave_semantica text NOT NULL,
 periodo varchar(7),
 umbral integer,
 vencimiento date,
 tipo_compromiso varchar(5),
 creada_en timestamptz NOT NULL,
 leida_en timestamptz,
 UNIQUE (usuario_id,clave_semantica),
 CHECK ((tipo='PRESUPUESTO_UMBRAL' AND periodo ~ '^[0-9]{4}-(0[1-9]|1[0-2])$'
   AND periodo IS NOT NULL AND umbral BETWEEN 1 AND 100 AND umbral IS NOT NULL
   AND vencimiento IS NULL AND tipo_compromiso IS NULL)
 OR (tipo IN ('VENCIMIENTO_PROXIMO','PAGO_VENCIDO') AND periodo IS NULL AND umbral IS NULL
   AND vencimiento IS NOT NULL AND tipo_compromiso IN ('COBRO','PAGO') AND tipo_compromiso IS NOT NULL
   AND (tipo <> 'PAGO_VENCIDO' OR tipo_compromiso='PAGO')))
);
CREATE INDEX notificaciones_bandeja ON notificaciones(usuario_id,creada_en DESC,id DESC);
CREATE INDEX notificaciones_no_leidas ON notificaciones(usuario_id,creada_en DESC,id DESC) WHERE leida_en IS NULL;
