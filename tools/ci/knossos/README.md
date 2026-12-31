# Register checks

The E2E register tests, protocol model histories and register workloads in chaos, stress and performance tests use Knossos.
Install Java and Maven. From the repository root, run the following once and repeat after changes to `pom.xml`.
The test host starts Java only on demand and never downloads dependencies.

```sh
mvn -B -f tools/ci/knossos/pom.xml dependency:copy-dependencies "-DoutputDirectory=$PWD/artifacts/knossos" "-DincludeScope=runtime"
```

Run the register controls with the normal test runner.

```sh
dotnet build tests/squirix.e2e.tests/Squirix.E2ETests.csproj -c Release
dotnet test --project tests/squirix.e2e.tests/Squirix.E2ETests.csproj -c Release --no-build --treenode-filter '/*/*/Register*Tests/*'
```

The test host sends independent registers to one Java process over its standard input. Each response must carry the next sequence number and a Boolean verdict.
An unavailable JVM, cancellation, a timeout or an invalid response fails the test. Archive replay also checks the original evidence, identities, effects and schedules.

After batch replay, `RegisterArchiveTests.VerifyCapturedBatch` checks the manifest, event and history digests, decodes the original calls and matches each key to its reported verdict.
This verification uses the completed report and runs without Java.
