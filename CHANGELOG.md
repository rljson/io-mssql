# Changelog

## [Unreleased]

- Add `entraCfg`: a connection config that signs in with a token of
  Microsoft Entra ID from the default Azure credential chain, encrypted,
  with an optional client ID of a managed identity
- Add `DbBasics.prepareDb`: prepares a database that exists already for
  an `IoMssql` (schemas and procedures) without creating a database or a
  login, so the role `db_owner` of that database is enough
- README.public.md describes how to install and use the package
- The conformance goldens follow `@rljson/io` with the column `version`
  of the revisions table
- The pnpm override of `eslint-plugin-tsdoc` moves from `package.json` to
  `pnpm-workspace.yaml`, so pnpm also applies the overrides listed there

## [0.0.1]

Initial commit.
