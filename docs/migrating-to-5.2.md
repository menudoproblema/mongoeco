# Migración a MongoEco 5.2

MongoEco 5.2.0 incluye una ruptura de API en la representación UUID.
Esta guía describe la actualización desde 5.1.0.

## Representaciones UUID

`mongoeco.types.UuidRepresentation` pasa a ser un `IntEnum` con los códigos
`UNSPECIFIED=0`, `PYTHON_LEGACY=3`, `STANDARD=4`, `JAVA_LEGACY=5` y
`CSHARP_LEGACY=6`. Una aplicación que ya usa PyMongo puede hacer la misma
comparación con colecciones de ambos clientes.

```python
from bson.binary import UuidRepresentation as PyMongoUUID

is_standard = collection.codec_options.uuid_representation == PyMongoUUID.STANDARD
```

MongoEco sigue funcionando sin instalar PyMongo. `CodecOptions` acepta los
miembros de MongoEco, los códigos enteros y las grafías históricas. Las
configuraciones que guardaron `"standard"` o cualquier otro modo textual siguen
leyéndose con `CodecOptions(uuid_representation=config["uuid_representation"])`.
`UuidRepresentation("standard")` también sigue funcionando.

Si tu código comparaba `mode.value == "standard"`, usa
`mode == UuidRepresentation.STANDARD`. Si guardaba `mode.value` en un formato
que requiere texto, escribe la grafía de configuración de forma explícita.

```python
from mongoeco.types import UuidRepresentation

configuration_names = {
    UuidRepresentation.UNSPECIFIED: "unspecified",
    UuidRepresentation.PYTHON_LEGACY: "pythonLegacy",
    UuidRepresentation.STANDARD: "standard",
    UuidRepresentation.JAVA_LEGACY: "javaLegacy",
    UuidRepresentation.CSHARP_LEGACY: "csharpLegacy",
}
mode = collection.codec_options.uuid_representation
config["uuid_representation"] = configuration_names[mode]
```

Para `STANDARD`, `.value` devuelve `4`, `str(mode)` devuelve `"4"` y la
serialización JSON directa del miembro produce un número. `UNSPECIFIED` sigue
siendo el valor predeterminado y ahora es falso en un contexto booleano. Usa
`is None` si la ausencia de una opción tiene un significado propio.

Los códigos eligen la política de lectura y escritura. El subtipo BSON sigue
siendo 4 para UUID estándar y 3 para cualquiera de las tres representaciones
legacy. Se conservan el orden de bytes de cada modo, las opciones heredadas,
`with_options` y la lectura de archivos SQLite existentes.
