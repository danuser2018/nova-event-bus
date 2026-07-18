# Registro de cambios

Todos los cambios notables de este proyecto se documentan en este fichero.

El formato está basado en [Keep a Changelog](https://keepachangelog.com/es-ES/1.1.0/)
y este proyecto adhiere a [Versionado Semántico](https://semver.org/lang/es/).

## Guía de uso

Cada versión se documenta bajo su número de versión y fecha de publicación.
Los cambios se agrupan en las siguientes categorías:

- **Añadido** — nuevas funcionalidades.
- **Cambiado** — cambios en funcionalidades existentes.
- **Obsoleto** — funcionalidades que serán eliminadas en versiones futuras.
- **Eliminado** — funcionalidades eliminadas en esta versión.
- **Corregido** — corrección de errores.
- **Seguridad** — correcciones de vulnerabilidades.

---

## [1.1.0] - 2026-07-18

### Corregido
- Soporte para serialización de campos `datetime` y `date` a cadenas de texto ISO-8601 al publicar eventos, y reconstrucción automática a objetos `datetime`/`date` al recibirlos.

## [1.0.0] - 2026-07-18

### Añadido

- Enlace simbólico a las skills transversales y de dominio de home-assistant en el directorio `.agent/skills`.
- Fichero `CONTRIBUTING.md` con el flujo de trabajo Trunk Based Development,
  convenciones de commits, guía de Pull Requests y buenas prácticas para
  desarrollo asistido con IA.
- Fichero `CHANGELOG.md` con el formato Keep a Changelog v1.1.0 en castellano.
- Clase base `Event` y decorador `@event` para el registro estático de eventos tipados vinculados a subjects de NATS.
- Interfaz abstracta `EventBusInterface` y clase de configuración `EventBusConfig` con carga desde variables de entorno.
- Cliente concreto `NatsEventBus` (y su alias unificado `EventBus`) implementando publicación, suscripción asíncrona, deserialización automática y reconexión resiliente a NATS.
- Suite completa de pruebas unitarias cubriendo la interfaz, el registro de eventos y simulando el comportamiento de NATS con mocks.
- Workflow de GitHub Actions `.github/workflows/pr-tests.yml` para validación automatizada de tests en PRs.

---

<!-- Plantilla para nuevas versiones:

## [X.Y.Z] - AAAA-MM-DD

### Añadido
-

### Cambiado
-

### Obsoleto
-

### Eliminado
-

### Corregido
-

### Seguridad
-

-->

[Sin publicar]: https://github.com/danuser2018/nova-event-bus/compare/HEAD...HEAD
