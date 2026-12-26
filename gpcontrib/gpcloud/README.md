## Build

`make -B` to build the extension for GPDB.

`make -B gpcheckcloud` to build `gpcheckcloud`.

## Test

### Run Unit Tests

`make test`

They need `python3` and the port 8553, but no S3 service.  `make -C test test`
does the same without `clang-format`.

### Test Code Coverage

`make coverage`

## Coding Style

Based on Google C++ style, especially:

- No tabs, 4 spaces only.
- CamelCase for classes, camelCase for methods and variables.
- Avoid pointers, use references as much as possible, unless returning NULL.
- Use exceptions properly, instead of checking returning values everywhere.
