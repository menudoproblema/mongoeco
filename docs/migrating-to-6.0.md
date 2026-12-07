# Migración de MongoEco 5.2 a 6.0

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
