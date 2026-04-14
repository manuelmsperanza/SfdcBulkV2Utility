# Feature Notes

## Java 25 baseline

The build now targets Java 25 (source, target, and release) so the project can adopt the latest language/runtime improvements while keeping Maven compiler settings aligned.

## Maven install reliability improvements

Core Maven plugins were upgraded to current stable versions in `pom.xml`, including resources, compiler, surefire, install, deploy, and site plugins.

## Quality improvements

- Added Javadoc on the main entrypoint and custom HTTP exception.
- Added a unit test that verifies `SfdcHttpResponseException` preserves the supplied message.
