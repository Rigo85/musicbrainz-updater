# Dependencias externas

- **mbslave**, Copyright Lukas Lalinsky, licencia MIT.
  Se carga externamente, sin modificaciones, desde el commit
  `be873443eb50ad07ce66089932f38a47fe5c7431`.
  https://github.com/acoustid/mbslave/tree/be873443eb50ad07ce66089932f38a47fe5c7431
  Su código no está incluido en este repositorio. El aplicador comprueba la
  huella del módulo que utiliza antes de cargarlo.
- Las dependencias Node.js están fijadas en `package-lock.json`; las de Python
  en `python/requirements.lock`. Cada dependencia conserva su propia licencia.
- La llave OpenPGP incluida es **pública**. Su procedencia y huella están en
  `keys/README.md`. No contiene una clave privada ni un token del Live Data Feed.
- Los volcados y paquetes MusicBrainz no se incluyen en el repositorio.
  Su acceso y condiciones pertenecen al proveedor:
  https://musicbrainz.org/doc/Live_Data_Feed
