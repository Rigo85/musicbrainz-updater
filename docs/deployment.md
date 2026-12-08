# Despliegue gestionado

El servicio admite una réplica explícita además de los destinos desechables.
No descubre ni elige una base activa por su nombre. El arranque no instala SQL,
concede permisos ni cambia otros procesos.

## Destino y secretos

`MB_UPDATER_DATABASE_URL_FILE` contiene la conexión; `MB_UPDATER_TARGET_FILE`
contiene la vinculación siguiente. Ambos deben ser archivos regulares privados
(0600), del usuario del servicio, fuera del repositorio y del volumen de datos si
ese sistema de archivos no respeta permisos Unix.

```json
{
  "host": "127.0.0.1",
  "port": 5432,
  "database": "musicbrainz_replica",
  "role": "musicbrainz_updater",
  "databaseOid": 12345,
  "serverMajor": 16,
  "schemaSequence": 31,
  "replicationEnabled": false
}
```

El OID del ejemplo es ficticio: se obtiene y revisa en la instalación real. Node
y Python contrastan endpoint, base, OID, usuario de sesión, rol efectivo y esquema
antes de operar. Reimportar en otra base exige revisar esta vinculación; no se
adopta automáticamente el nuevo OID. Sin este archivo solo se permiten las bases
de laboratorio, y un archivo presente pero inválido nunca cae al modo laboratorio.

`MB_UPDATER_LAB_CONFIG_FILE` conserva su nombre por compatibilidad. En destinos
gestionados contiene la misma configuración de Python, upstream fijado, caché,
token privado, ámbito de tablas, almacenamiento y horario que usa el laboratorio.
Nunca se coloca el DSN ni el token en argumentos o en el entorno PM2.

## Preparación y espera

1. Verificar identidad de base, PostgreSQL 16, perfil `mb-sql-v1`, montaje y espacio.
   Respaldar definiciones previas y disponer de una base recuperable.
2. Instalar explícitamente las migraciones de `database/`, con la pausa inicial.
   Instalar el manifiesto de alcance revisado y conceder los permisos mínimos
   comprobados por `python/writer_permissions.py`. Es una operación administrativa
   separada; el rol de ejecución no es propietario ni tiene DDL persistente.
3. Reservar las conexiones del escritor, lectores y operación. El escritor usa
   como máximo tres conexiones; no modificar parámetros globales como efecto del
   arranque. Preparar el rol con `default_transaction_read_only=on` mientras se
   mantenga en espera.
4. Ejecutar `node dist/src/cli.js preflight`. Abre una transacción explícita de
   solo lectura, valida perfil/estructura/checkpoint y comprueba almacenamiento.
   No consulta el feed, instala tablas, descarga paquetes ni publica generaciones.
5. Arrancar con `serve --standby`. Comprueba al iniciar y cada cinco minutos;
   `replicationEnabled: false` bloquea las rutas de escritura incluso si alguien
   intenta ejecutar `run-once` o invocar directamente el aplicador Python.

Estos permisos y comprobaciones no convierten el proyecto en un instalador
universal. El perfil, las exclusiones y el manifiesto deben corresponder a la
réplica importada. Las migraciones no son idempotentes: no repetirlas a ciegas.

## Lanzador y PM2

El lanzador se instala fuera del volumen de datos y usa únicamente módulos
integrados de Node. Puede ejecutarse con el Node 22 existente; el proceso de
trabajo usa Node 24 por una ruta propia verificada después de comprobar el
montaje. No sustituir el Node global ni compartir un runtime mutable con otra app.

Ejemplo de configuración privada del lanzador:

```json
{
  "mountPoint": "/media/example",
  "uuid": "EXAMPLE-1234",
  "fsType": "ext4",
  "codeRoot": "/media/example/updater/release",
  "nodeBinary": "/media/example/updater/runtime/node24/bin/node",
  "databaseFile": "/private/updater/database.secret",
  "runtimeConfig": "/private/updater/runtime.json",
  "targetFile": "/private/updater/target.json",
  "mode": "standby"
}
```

PM2 debe ejecutar el binario Node directamente, con el lanzador como argumento
y `interpreter: 'none'`; así el contenedor JavaScript de PM2 no impide ejecutar
la entrada del módulo. Véase `bootstrap/ecosystem.example.cjs`. Revisar que exista
el proceso hijo, que aparezca `preflight` correcto en el registro y que parar el
servicio termine también el grupo propio de hijos. «Online» por sí solo no basta.

La persistencia tras reiniciar el host es una operación separada sobre la lista
guardada de PM2. Revisar la diferencia y conservar entradas ajenas. El código
nunca ejecuta `pm2 save`, `resurrect`, reinicios globales ni configura systemd.

## Activación posterior

No activar hasta validar el consumidor frente a redirecciones, mantenimiento y
publicación de una nueva generación. Con esa condición satisfecha, una operación
revisada cambia la vinculación, el modo del lanzador, la configuración de solo
lectura del rol y la pausa durable; no basta reiniciar PM2. La primera corrida
debe ser supervisada antes de dejar el horario diario activo.

Una vez activado, la pausa de usuario vive en PostgreSQL. Un reinicio del proceso
no la elimina. `standby` nunca aplica incrementos aunque cambie esa pausa.

## Verificación y recuperación

- Comparar checkpoint, perfil y contadores antes/después del despliegue en espera:
  deben conservarse y no debe haber paquetes ni corridas nuevas.
- Revisar permisos efectivos, presupuesto de conexiones, montaje por UUID, reserva
  de espacio y WAL; los umbrales son límites operativos, no predicciones de carga.
- Conservar logs propios mediante la rotación existente, sin duplicar rotadores.
- Ante un problema de despliegue, detener solamente el actualizador. No restaurar
  la base ni borrar paquetes por un error del lanzador.
- Ante un cambio de esquema o paquete faltante, detener el avance y revisar el
  procedimiento de reimportación. Nunca saltar secuencias ni actualizar mbslave
  automáticamente para intentar continuar.

El ensayo de destino gestionado se ejecuta con
`node --test dist/test/managed-pg.test.js`, usando la misma configuración privada
de administración de PostgreSQL desechable descrita en la guía de laboratorio.
