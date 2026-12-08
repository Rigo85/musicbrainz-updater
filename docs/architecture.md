# Arquitectura

```mermaid
flowchart LR
    PM2 --> Launcher[Lanzador: verifica el volumen]
    Launcher --> Node[Coordinador Node.js]
    Feed[MetaBrainz Live Data Feed] --> Node
    Node --> Cache[Caché de paquetes verificados]
    Node --> Python[Aplicador Python + mbslave]
    Cache --> Python
    Python --> PG[(Réplica PostgreSQL)]
    Node --> PG
    PG --> Reader[Consumidor de mb-sql-v1]
```

PostgreSQL es la autoridad de checkpoint, pausa, intentos y recibos. Los archivos
de caché no son prueba suficiente de que un paquete fue aplicado. La transacción
de cada paquete incluye su checkpoint y recibo; publicar disponibilidad es un
paso posterior que comprueba el contrato de lectura.

El coordinador descarga antes del mantenimiento. La exclusión del aplicador vive
en su conexión PostgreSQL y sobrevive a la pérdida del padre Node. Un segundo
proceso no puede aplicar otro lote mientras el primero conserva esa exclusión.

Las guardas verifican montaje y espacio durante la corrida. El aplicador mantiene
su propio monitor para cancelar su conexión aun si pierde al coordinador. Estas
guardas no son cuotas de disco ni garantizan recuperación ante cualquier fallo
de hardware.

La aplicación consumidora conserva sus propias identidades, decisiones y datos.
El actualizador solo cambia la réplica y publica su versión. Seguir redirecciones
de MBID corresponde al consumidor; no implica unir sus artistas ni sus pistas.

No se instala ni actualiza software al iniciar. Una migración, cambio de llave,
ampliación de permisos o cambio de alcance requiere una operación explícita.
