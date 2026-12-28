# Contributing to squirix

Send bug reports, API feedback, and durability questions through [GitHub Issues](https://github.com/squirix/squirix/issues).

## How to help

### Report bugs

- Open an issue at [github.com/squirix/squirix/issues](https://github.com/squirix/squirix/issues) with clear steps to reproduce.
- Add logs, error messages, or screenshots when possible.

### Suggest features

- Use issues for proposals or ideas.
- Keep it short and explain the use case.

### Branching model

- **`develop`** — integration branch for day-to-day work. Open pull requests against `develop`.
- **`main`** — stable release branch. Changes land here via a release pull request (`develop` → `main`).
- **Releases** — tag a commit on `main` with `v*` (for example `v0.2.0`) to trigger the Release workflow.

Typical flow:

```text
feature/my-fix → develop → main → tag vX.Y.Z
```

### Submit changes

1. Fork the repo, branch from `develop`, and create a feature branch:

   ```bash
   git checkout develop
   git pull
   git checkout -b my-fix
   ```

2. Install the SDK selected by [global.json](global.json), then build and run tests. Trust the ASP.NET Core HTTPS
   development certificate once per machine:

   ```bash
   dotnet build squirix.slnx --configuration Release
   dotnet dev-certs https --trust
   dotnet test --solution squirix.slnx --configuration Release --no-build
   ```

   CI runs [`tools/ci/ensure-dev-https-cert.cs`](./tools/ci/ensure-dev-https-cert.cs) before tests.

3. Open a pull request targeting `develop` with a short description.
   Link related issues with closing keywords (`Fixes #123`, `Closes #123`, or `Resolves #123`) in the PR
   title or body. GitHub auto-closes linked issues when the PR merges into the default branch (`develop`).

### Smoke and integration tests

Smoke is a small E2E selection marked `Suite=Smoke`. It launches the built server host in a separate process
and uses the exported SDK and HTTP health/metrics endpoints. It requires a trusted HTTPS development certificate.
After building the solution, run it with:

```text
dotnet test --project tests/squirix.e2e.tests/Squirix.E2ETests.csproj -c Release --no-build --treenode-filter "/*/*/*/*[Suite=Smoke]"
```

Detailed endpoint authentication, startup validation, and trace propagation checks live in server integration tests.
Smoke scenarios and their process fixture cannot reference server or server TestKit namespaces.

### Continuous integration

- **Pull requests targeting `develop`** — Linux (`ubuntu-latest`) build and tests provide the fast feedback path.
- **Pushes to `develop` or `main`, and pull requests targeting `main`** — run the cross-OS build and test matrix
  (`ubuntu-latest`, `windows-latest`, `macos-latest`).
- **Scheduled and manual runs** — the same full cross-OS matrix runs weekly and on `workflow_dispatch`.

## Guidelines

- Keep code simple and readable.
- Add tests when you change behavior.
- Be respectful in discussions.

## Documentation

Documentation-only pull requests must pass `npx markdownlint-cli2` (see `.markdownlint-cli2.jsonc` in the repository
root). CI runs the same check automatically when a pull request changes Markdown files.

Optional local hook (auto-fix on commit for staged `*.md`, then fail if issues remain):

```bash
dotnet run --file tools/ci/install-git-hooks.cs --
```

This sets `core.hooksPath` to `.githooks` in your local clone. The pre-commit hook runs
`tools/ci/markdownlint-staged.cs`, which calls `npx markdownlint-cli2 --fix` on staged Markdown and re-stages fixes.
Requires Node.js (`npx`).

## License

By contributing, you agree your code is under the [Apache 2.0 License](./LICENSE).

## Repository scripts

Write new scripts as C# file-based apps and run them with `dotnet run --file path/to/script.cs --`.
Share source with `#:include` when needed. Use shell only for SDK bootstrap, Git hook entry points and process handoff
that requires `exec`. The source check rejects additional shell, PowerShell, batch and Python scripts.
Run `dotnet run --file tools/ci/clean-bin-obj.cs --` to remove local build outputs.
