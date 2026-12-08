# MongoEco 6.1.0

MongoEco 6.1 permite probar con PyMongo qué hace una aplicación cuando
una escritura se aplica y se pierde la respuesta. También incorpora copias
lógicas con tipos BSON y cursores nativos para agregaciones sin colección.
[Changelog](../CHANGELOG.md#610---2026-12-08)

## Reintentos con PyMongo

Con `mongoeco_uri`, el failpoint `failCommand` admite dos fases locales.
`afterWrite` se aplica a escrituras CRUD confirmadas. Si la aplicación repite
un `$inc` tras perder la respuesta, puede incrementar dos veces. `afterCommit`
cierra la conexión después de confirmar una transacción en Memory o SQLite.
PyMongo puede repetir `commitTransaction` con los mismos `lsid` y `txnNumber`.
Otro cliente ya puede leer el cambio antes del segundo intento. Las pruebas de
elecciones, rollback de réplica y confirmación por mayoría siguen requiriendo
MongoDB real. [Configuración y ejemplos](wire-diagnostics.md#perder-la-respuesta-de-una-escritura-aplicada)

## Actualización desde 6.0

- **Índices wildcard.** Compara la definición original de cada índice `$**` con
  la que devuelve `list_indexes()`. Si el índice debía llevar
  `wildcardProjection` y esa opción se perdió al crearlo con 6.0, recréalo
  con la definición original. Un índice creado deliberadamente sin proyección
  sigue siendo válido. Memory y SQLite conservan la proyección en los dialectos
  7.0, 8.0 y 9.0. [Contrato de índices](../COMPATIBILITY.md#índices-wildcard-y-copias-lógicas-locales)
- **Índices vectoriales SQLite.** La distribución base `mongoeco` incluye
  USearch. En las actualizaciones locales con pip y uv desde 6.0.0, el índice
  existente se pudo consultar, actualizar y volver a abrir. El extra
  `vector` es opcional. [Instalación](../README.md#install-and-try-it)
- **Copias lógicas.** `export_database` y `restore_database` conservan
  documentos, tipos BSON, índices y opciones de colección entre motores
  nativos. La copia se materializa en memoria. Para restaurarla, los nombres
  de las colecciones deben estar libres en el destino. [Ejemplo de ida y vuelta](../COMPATIBILITY.md#índices-wildcard-y-copias-lógicas-locales)

## API de aplicación

- `Database.aggregate()` admite pipelines iniciados con `$documents`, con
  tamaño de lote y cierre de cursor. En async, tanto abrir como cerrar el
  cursor requiere `await`. [Agregación sin colección](runtime-reference.md#native-database-operations-in-61)
- El argumento local `read_at` fija `$$NOW` durante el consumo del cursor de
  `find` o `aggregate`. La expiración TTL sigue el reloj del cliente.
  [Ejemplo con fecha UTC](../COMPATIBILITY.md#instante-explícito-de-lectura)
- `mongoeco.errors.unsupported_capability(error)` permite clasificar las
  limitaciones que MongoEco identifica explícitamente. Devuelve la operación,
  la opción, el motor y el dialecto, o `None` si falta ese diagnóstico.
  [Contrato y casos probados](../tests/integration/api/test_database_aggregate_and_capabilities.py)

## Evidencia del candidato

La validación de CI registrada aquí es anterior al prefiltrado de `$in` con
orden o igualdad adicional en SQLite. El SHA que incluya esa mejora requiere
su propia validación antes de etiquetar.

La CI de `main` pasó en `c3ce9588055004bffa882a066c0f05cabe13dab3`. Verificó
el wheel en Python 3.13, 3.14 y 3.15, la matriz de doce combinaciones del kit
pytest y 51.141 de 51.646 líneas en Python 3.14 (99,02219 %). Los diferenciales
con PyMongo 4.20.2 pasaron contra MongoDB 7.0.43, 8.0.32 y 9.0.2 en standalone
y replica set. [CI del candidato](https://github.com/menudoproblema/mongoeco/actions/runs/48127100364)

La publicación tiene su propio registro. Al cerrar la entrega se añadirán aquí
el SHA etiquetado, la ejecución del tag, los enlaces a PyPI y GitHub Release y
los SHA-256 del wheel y del sdist descargados de PyPI.
