# MusicBrainz Updater

Actualizador incremental de una réplica PostgreSQL de MusicBrainz. Descarga los
cambios pendientes del **Live Data Feed**, verifica sus firmas y los aplica en
orden, con recuperación durable tras interrupciones.

Node.js programa y supervisa las corridas; Python aplica los paquetes mediante
`mbslave`; PostgreSQL conserva el progreso. PM2 supervisa el proceso. No requiere
Solr, Redis ni un cron del sistema.

## Estado

El motor está implementado y ensayado sobre una copia completa en PostgreSQL 16,
incluidas interrupciones antes y después del commit, permisos restringidos y
lectores concurrentes. Admite destinos gestionados con identidad explícita y
bloqueo de activación. **El despliegue actual permanece en modo de espera:**
comprueba la conexión y el almacenamiento, pero no aplica incrementos.

Esta versión integra el contrato de lectura `mb-sql-v1` de Hirmos. No es todavía
un instalador universal para cualquier réplica de MusicBrainz. No modifica la
base de la aplicación, sus usuarios, sus archivos musicales ni sus decisiones
de identidad.

## Cómo funciona

1. Consulta la última secuencia disponible y fija el objetivo de la corrida.
2. Descarga únicamente los incrementos posteriores al checkpoint local.
3. Verifica tamaño, estructura, secuencia y firma OpenPGP de cada paquete.
4. Coordina el mantenimiento con los lectores y aplica una transacción por paquete.
5. Guarda los cambios y su recibo en la misma transacción.
6. Valida índices, funciones y secuencia antes de publicar la nueva generación.

Si se interrumpe, continúa desde los recibos confirmados; no vuelve a aplicar
paquetes ya guardados. Una corrida larga no se cancela por alcanzar un tiempo
global arbitrario. Las peticiones de red, consultas SQL y cancelaciones sí tienen
límites, y los reintentos tienen presupuestos persistentes.

## Qué incluye

- Programación diaria y recuperación de horarios perdidos con `node-cron`.
- Pausa durable, exclusión entre procesos y solicitudes idempotentes.
- Validación de firmas con una llave de confianza fijada y `gpgv` sin red.
- Alcance explícito de tablas y comprobación de filas afectadas.
- Rol escritor sin privilegios administrativos ni permisos para alterar el esquema.
- Guardas de montaje, espacio disponible y tamaño del WAL.
- Lanzador que espera el volumen de datos y detiene solo sus propios procesos.
- Estado y diagnósticos sin credenciales ni respuestas privadas del proveedor.

No descarga música, no importa el volcado inicial y no envía escuchas a
ListenBrainz. Necesita una réplica inicial coherente y acceso al Live Data Feed.

## Desarrollo

Requisitos: Node.js 24, npm, Python con las dependencias fijadas en
`python/requirements.lock`, PostgreSQL 16 y `gpgv`. Los ensayos PostgreSQL necesitan
un servidor **desechable** dedicado; no usan la base activa.

```sh
npm ci --ignore-scripts
npm run build
npm test
npm run test:python
npm run test:discovery
npm run test:storage
npm run test:bootstrap
npm run test:signatures
npm run cli -- --help
```

La preparación de Python, `mbslave`, la base de prueba y los comandos integrados
se documentan en [la guía de laboratorio](docs/laboratory.md). `mbslave` se usa
sin modificar y con un commit fijado; no se descarga ni actualiza al arrancar.

## Operación y configuración

La configuración real y los secretos van fuera del repositorio. El servicio no
instala migraciones al arrancar ni ejecuta `pm2 save`. La plantilla de PM2 está
en `bootstrap/ecosystem.example.cjs`.

- [Guía de laboratorio, configuración y recuperación](docs/laboratory.md)
- [Despliegue gestionado y activación](docs/deployment.md)
- [Arquitectura y límites](docs/architecture.md)
- [Llave de firma y procedencia](keys/README.md)
- [Dependencias externas](THIRD_PARTY.md)

Antes de habilitar la réplica activa debe comprobarse la compatibilidad del
consumidor con fusiones, redirecciones de MBID y recuperación de mantenimiento.
Superar los ensayos de laboratorio no sustituye esa comprobación.

## Estructura

| Directorio | Responsabilidad |
|---|---|
| `src/` | Coordinación, descarga, programación y publicación |
| `python/` | Aplicador, firmas, alcance, permisos y guardas |
| `database/` | Migraciones explícitas del estado del actualizador |
| `bootstrap/` | Lanzador independiente y plantilla PM2 |
| `test/` | Pruebas unitarias e integradas |
| `keys/` | Llave pública de verificación |

El proyecto no está afiliado a MetaBrainz. Documentación del proveedor:
https://musicbrainz.org/doc/Live_Data_Feed

## Licencia

GNU Affero General Public License v3.0, **AGPL-3.0-only**, igual que Hirmos.
Consulta [LICENSE](LICENSE). Las dependencias conservan sus propias licencias.
