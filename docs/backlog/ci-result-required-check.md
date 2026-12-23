# Make `CI result` the required check on `main`

2026-12-14

The `main` ruleset only blocks deletion and non-fast-forward pushes (read with
`gh api`, 2026-12-24), and there is no classic branch protection. `ci.yml` has
the `CI result` job over every check job. It is a repository setting; nothing in
the tree changes.
