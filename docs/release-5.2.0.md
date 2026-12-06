# MongoEco 5.2.0

Candidato preparado el 6 de diciembre de 2026. La base es MongoEco 5.1.0.
El [changelog](../CHANGELOG.md#520---2026-12-06) recoge el alcance de la entrega.

La versión 5.2.0 incorpora de forma deliberada una ruptura de API en
`UuidRepresentation`. Es una excepción a la política SemVer del proyecto.
`.value` devuelve el código entero de PyMongo y `UNSPECIFIED` pasa a ser falso
en un contexto booleano. La [guía de migración](migrating-to-5.2.md) muestra
cómo adaptar comparaciones y configuraciones persistidas. Se conservan las
grafías de configuración, la representación BSON de los UUID y la lectura de
archivos SQLite existentes.

## Validación con PyMongo

El perfil `4.20` sigue cubriendo `4.20.x`. El pin de CI y la
[matriz de perfiles](../tests/fixtures/pymongo_profile_matrix.json) usan
PyMongo 4.20.2 como extremo superior validado.

La validación local de la implementación con los SDK oficiales 4.20.1 y 4.20.2
en macOS ARM64 comprobó los focales de UUID y BSON, las rutas directa y wire de
Memory y SQLite, y el kit de CI. Los 54 sondeos de aceptación produjeron el
mismo resultado con ambos parches. La matriz completa conserva los resultados
de aceptación y rechazo registrados con el pin anterior.

El [checklist de release](release-checklist.md) describe la validación de los
artefactos y los gates de publicación.
