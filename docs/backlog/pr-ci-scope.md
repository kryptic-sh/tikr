# Run only the CI jobs a pull request needs

2026-11-28

Asked by the owner: a pull request runs every job of `ci.yml`, whatever files it
touches. No workflow filters by path. Not started.

- **How, without a new dependency:** a first job lists the PR's changed files
  against its base (`git diff --name-only`) and maps them to the jobs that need
  them, which read its outputs in their `if:`. Changes to `.github/`, the
  lockfile or the toolchain pin select everything; a changed crate selects its
  reverse dependencies too. A path-filter action such as `dorny/paths-filter`
  would be a new dependency, which is the owner's call.
- **Keep:** pushes to `main`, tags and scheduled runs still run everything. A
  skipped job says why in the run summary. A job skipped by `if:` reports as
  skipped, which `CI result` must tolerate.
