# Rules for changing velox4j

Only rules that the compiler, the tests and CI don't check.

## Where an API goes

Follow the list in the doc of `Session`: `session.xxxOps()` if the caller has only a session, a method
on the object if it has a C++ object, and the plural class (such as `BaseVectors`) if it has Java data.

## Classes that are sent to Velox as JSON

- Call `checkNotNull` in the constructor for every field that Velox requires, and mark the others
  `// Nullable.`. Velox's `create` or `deserialize` of the class decides: a field is optional only if
  the code handles its absence. Otherwise a missing value fails only later, inside Velox.
- Hold only plain Java data, never a C++ object such as a `RowVector`. These classes are
  Java-serialized and read back without a session. Keep vectors as `SerializedVectors`.

## Serde tests

A new or changed class needs a round trip in `serde/*SerdeTest`, with samples that show a mistake:

- Different values for fields of the same type, otherwise a mix-up isn't noticed.
- `true` for a boolean, because a lost one comes back as `false`.
- Every optional field once with a value and once null.
- Every value of an enum, sent through Velox and not only through Java.

## Comparing vectors

Compare restored vectors, never their serialized bytes. Velox doesn't promise the same bytes for the
same vector.
