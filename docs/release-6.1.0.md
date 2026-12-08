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

El candidato inicial se validó antes de incorporar el prefiltrado de `$in` con
orden o igualdad adicional en SQLite.

La CI de `main` pasó en `c3ce9588055004bffa882a066c0f05cabe13dab3`. Verificó
el wheel en Python 3.13, 3.14 y 3.15, la matriz de doce combinaciones del kit
pytest y 51.141 de 51.646 líneas en Python 3.14 (99,02219 %). Los diferenciales
con PyMongo 4.20.2 pasaron contra MongoDB 7.0.43, 8.0.32 y 9.0.2 en standalone
y replica set. [CI del candidato](https://github.com/menudoproblema/mongoeco/actions/runs/48127100364)

## Evidencia de publicación

MongoEco 6.1.0 se publicó en PyPI y GitHub con el tag `v6.1.0` sobre el commit
`e6c8210b28a2e04048f466d98cb898a401738b3d`.
[PyPI](https://pypi.org/project/mongoeco/6.1.0/) · [GitHub Release](https://github.com/menudoproblema/mongoeco/releases/tag/v6.1.0)

La CI de `main` y la del tag pasaron sobre el commit publicado. Ambas ejecutaron
las suites de Python 3.13, 3.14 y 3.15 y los diferenciales con PyMongo 4.20.2
contra MongoDB 7.0.43, 8.0.32 y 9.0.2 en standalone y replica set.
[CI de main](https://github.com/menudoproblema/mongoeco/actions/runs/48151559100) · [CI de v6.1.0](https://github.com/menudoproblema/mongoeco/actions/runs/48164115950)

Tras la aprobación del entorno `pypi`, el trabajo de publicación verificó los
hashes y publicó ambos archivos. Los SHA-256 calculados al descargarlos de PyPI
coinciden con el manifiesto de la CI del tag.
[Trabajo de publicación](https://github.com/menudoproblema/mongoeco/actions/runs/48164115950/job/147850529054) · [Archivos en PyPI](https://pypi.org/project/mongoeco/6.1.0/#files)

| Archivo | SHA-256 |
| --- | --- |
| `mongoeco-6.1.0-py3-none-any.whl` | `dc6b75005f38143c1d13303db0a6171486161b486319100eb53fc5bba3b78556` |
| `mongoeco-6.1.0.tar.gz` | `d39d1c952cc5a0097c67f6f3ae8a515d1db5de7fffd40c1689e47f94e9e458ef` |
