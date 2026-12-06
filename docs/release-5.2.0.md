# MongoEco 5.2.0

Publicada el 6 de diciembre de 2026 en [PyPI](https://pypi.org/project/mongoeco/5.2.0/)
y en [GitHub Releases](https://github.com/menudoproblema/mongoeco/releases/tag/v5.2.0).
La etiqueta `v5.2.0` apunta al commit
`28c317a020f48b412d964cc88d407812d31cd21d`. La base es MongoEco 5.1.0.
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

## Evidencia de publicación

La [CI de `main`](https://github.com/menudoproblema/mongoeco/actions/runs/47635996971)
y la [CI de `v5.2.0`](https://github.com/menudoproblema/mongoeco/actions/runs/47650935736)
pasaron sobre el commit publicado. Ambas superaron los diferenciales con
MongoDB real 7.0, 8.0 y 9.0. El
[job de publicación](https://github.com/menudoproblema/mongoeco/actions/runs/47650935736/job/146100132419)
usó el wheel y el sdist del run del tag y los publicó mediante Trusted Publishing
tras la aprobación del entorno `pypi`.

Los SHA-256 de los [archivos de PyPI](https://pypi.org/project/mongoeco/5.2.0/#files)
coinciden con el manifiesto del run del tag.

| Archivo | SHA-256 |
| --- | --- |
| `mongoeco-5.2.0-py3-none-any.whl` | `6aa54d71bc73dbb812796a458609e9558068912a7101e9207a36da36a41b304c` |
| `mongoeco-5.2.0.tar.gz` | `776b46668797eaa248f0e07500dee8d18d5beed852f7e0883db66bac1c156240` |

Una instalación limpia desde PyPI verificó MongoEco 5.2.0 con PyMongo 4.20.2 y
la escritura y lectura de un UUID estándar.
