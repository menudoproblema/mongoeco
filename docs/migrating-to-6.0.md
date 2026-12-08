# Migración de MongoEco 5.2 a 6.0

## Search en 6.0

El explain, las capabilities y el perfil de conformidad conservan `search-v1`.
El SPI de motores sigue en la versión 2. Para distinguir las superficies de
5.2 y 6.0, consulta la versión de MongoEco o el estado de las deprecaciones.
El formato de los collectors simples y nombrados se mantiene.

Un hit devuelve los campos BSON originales. Si tu aplicación leía
`hit["searchHighlights"]` para mostrar pasajes generados, añade una proyección
después de `$search` y solicita `highlight` en la etapa de búsqueda.

```python
{"$project": {"title": 1, "highlights": {"$meta": "searchHighlights"}}}
```

Puedes incluir `"searchHighlights": 1` en esa misma proyección para leer
un campo almacenado con ese nombre. Los pasajes quedan en `highlights`.

| Uso en 5.2 | Sustituto en 6.0 |
|---|---|
| `countPreview` en explain | Ejecuta `$searchMeta` con el mismo predicado y collector `count`. Lee `count.total` o `count.lowerBound`. Con umbral, consulta también `exact` y `cappedByThreshold`. |
| `facetPreview` | Ejecuta el collector `facet` de `$searchMeta`. Lee `facet.buckets` o `facet.facets[nombre].buckets` para facets nombradas. |
| `highlightPreview` | Proyecta los pasajes de cada hit con `$meta`. |
| `executionStats.matchedCount` | Lee `queryMatchedCount` para coincidencias y `returnedHitCount` para hits devueltos. Un recuento desconocido se expresa mediante `None` y disponibilidad `unavailable`. |
| Construcción de una traza ejecutada | Entrega el `operation_id` de la petición, `context_bound=True` y `snapshot_captured=True` después de ejecutar sobre esa vista. Las trazas planificadas admiten la ausencia de esa evidencia. |

El catálogo de intercambio de 6.0 usa el pin `org.mongoeco:mongodb@3.0.0`.
Para requisitos externos, adopta los perfiles y el snapshot de la misma versión.
Para actualizar el catálogo, el snapshot y los perfiles juntos, consulta la
[adopción del catálogo CXP 3.0.0](cxp-exchange.md#catalog-300-adoption).
La instalación base mantiene CXP, su intercambio y las demás dependencias.
Puedes verificar las migraciones de colección y del proveedor con
`python -m pytest tests/integration/api/test_search_regressions.py tests/unit/core/test_search_execution.py`.

## Consultas con predicados Python

En 5.2, una colección admitía expresiones de texto como la pertenencia
a una lista. En 6.0, el intérprete de `$where` rechaza esa sintaxis. Para
documentos con un campo numérico escalar `age`, esta consulta de 5.2

```python
users.find({"$where": "this.age in [12, 15]"})
```

se escribe así en 6.0

```python
users.find({"age": {"$in": [12, 15]}})
```

El evaluador local de 5.2 también admitía funciones Python. Al pasar una
función a una colección con el SDK instalado, la codificación BSON ya podía
rechazarla antes de llegar al evaluador. En 6.0 el propio evaluador exige
texto incluso cuando se invoca directamente.

Para comparar dos campos numéricos, se puede usar un filtro como
`{"$expr": {"$lt": ["$used", "$quota"]}}`. Si conservas un predicado en
texto, comprueba los operadores admitidos y los límites de longitud y
complejidad. [Sintaxis de los predicados locales](../COMPATIBILITY.md#predicados-locales-con-where)

Una ruta ausente en un documento heterogéneo deja de interrumpir una
comparación como `this.saldo < -5`. El signo del literal se admite. Para
seleccionar específicamente los documentos sin ese campo, usa
`{"saldo": {"$exists": False}}`. Los decimales BSON se comparan con su
precisión original y `and` y `or` conservan el valor del operando elegido.

## SQLite en fichero

Al abrir una base existente, el motor actualiza las entradas auxiliares de
los índices cuando lo exige la versión del esquema. Las aperturas posteriores
reutilizan esas entradas. SQLite admite un escritor físico por fichero. Si
una transacción mantiene una escritura abierta, otra escritura puede tener
que esperar incluso cuando modifica otra fila. En aplicaciones concurrentes,
termina la primera transacción antes de esperar a la segunda escritura.
[Concurrencia de escritura](architecture/storage-engines.md#concurrencia-de-escritura-en-un-fichero-sqlite)

Una lectura TTL puede avanzar mientras otro cliente posee el escritor WAL.
La lectura excluye las filas ya caducadas de su snapshot. Cuando se libera
el escritor, una operación posterior puede completar la purga y publicar el
evento de expiración.

## Transacciones y resultados de escritura

Si una actualización de saldo intenta sumar un número a un campo de texto,
el código 14 revierte también las escrituras previas de esa transacción.
Capturar la excepción y ejecutar otra operación en la misma transacción
produce 251. Corrige el dato antes de iniciar una transacción nueva. Si el
error del commit lleva la etiqueta `UnknownTransactionCommitResult`, reintenta
ese commit para resolver su resultado.

Si una colección hereda `w=0`, consulta el contador solo cuando esté disponible.

```python
result = users.update_many({"active": False}, {"$set": {"archived": True}})
if result.acknowledged:
    print(result.modified_count)
```

Para recibir el documento de `find_one_and_update`, usa una colección con
`WriteConcern(w=1)`. Con `w=0` el retorno público es `None` incluso cuando se
ha realizado el cambio. [Contrato de escritura](../COMPATIBILITY.md#frontera-bson-publica)


Un error de validación de documento dentro de un lote transaccional se comunica
en la llamada a `insert_many`. Al procesar un cursor de agregación, un error de
ejecución también puede surgir durante la iteración. Maneja la excepción al
consumir el cursor y reinicia la transacción si el servidor la ha abortado.
Un rechazo 263 indica que la operación solicitada está prohibida en esa
transacción. El estado posterior depende del comando.

MongoEco permite `collection.drop(session=s)` y `collection.rename(nombre, session=s)`
en sus colecciones nativas de Memory y SQLite como extensión local. El cambio
de catálogo resulta visible a otros clientes al confirmar y se deshace al
abortar. Con PyMongo y un replica set MongoDB, esos métodos envían los comandos
`drop` y `renameCollection`. El servidor los rechaza con el código 263 y permite
continuar la transacción. MongoEco reproduce ese rechazo al invocar los comandos
mediante `database.command` o el protocolo wire.

## Fechas BSON fuera del rango de Python

El motor conserva los milisegundos con signo de las fechas que genera una
conversión, incluso si representan un año fuera del rango de `datetime`.
Para leer uno de esos valores con el códec predeterminado, proyecta los
milisegundos en el servidor local antes de materializar el documento en Python.

```python
row = next(iter(records.aggregate([
    {"$match": {"_id": record_id}},
    {"$project": {"_id": 0, "millis": {"$toLong": "$date"}}},
])))
```

Una lectura directa de una fecha fuera del rango de `datetime` produce
`InvalidBSON` con el códec predeterminado. En una proyección, `$toString`
admite años UTC de cuatro cifras, incluido el año bisiesto `0000`. Fuera
de ese intervalo, el formato de fecha produce el error 18537. Ese error
también llega al llamador si se utiliza `$convert` con `onError`.

Para una fecha fuera del calendario de Python, MongoEco admite aritmética en
milisegundos, segundos, minutos y horas UTC dentro del intervalo BSON. Las
operaciones que necesitan un calendario fuera del dominio admitido, como
sumar meses, producen el error 241.
