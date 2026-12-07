# Migración de MongoEco 5.2 a 6.0

## Consultas con predicados Python

En 5.2, la API directa aceptaba funciones Python como valor de `$where`.
En 6.0 se rechazan al preparar el filtro. Si los documentos tienen un campo
numérico `age`, esta consulta de 5.2

```python
users.find({"$where": lambda doc: doc["age"] < 18})
```

se puede escribir así en 6.0

```python
users.find({"age": {"$lt": 18}})
```

Para comparar dos campos numéricos, se puede usar un filtro como
`{"$expr": {"$lt": ["$used", "$quota"]}}`. Si conservas un predicado en
texto, comprueba los operadores admitidos y los límites de longitud y
complejidad. [Sintaxis de los predicados locales](../COMPATIBILITY.md#predicados-locales-con-where)

## SQLite en fichero

Al abrir una base existente, el motor actualiza las entradas auxiliares de
los índices cuando lo exige la versión del esquema. Las aperturas posteriores
reutilizan esas entradas. SQLite admite un escritor físico por fichero. Si
una transacción mantiene una escritura abierta, otra escritura puede tener
que esperar incluso cuando modifica otra fila. En aplicaciones concurrentes,
termina la primera transacción antes de esperar a la segunda escritura.
[Concurrencia de escritura](architecture/storage-engines.md#concurrencia-de-escritura-en-un-fichero-sqlite)
