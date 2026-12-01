<!--
@license
Copyright (c) rljson

Use of this source code is governed by terms that can be
found in the LICENSE file in the root of this package.
-->

# Sign in with Entra ID to an existing database

## Motivation

- Azure SQL Database can allow Microsoft Entra ID only: no SQL logins, no
  passwords. A program then signs in with a token of its identity, e.g.
  a managed or a workload identity.
- `io-mssql` could only start from scratch: `initDb` and
  `IoMssql.example` create a database and a login with a password. That
  needs server-level rights, which a database owner does not have, and a
  password, which Entra-only servers refuse.

## Strategy

- Check what the driver already supports: `tedious` signs in with
  `azure-active-directory-default`, the default Azure credential chain,
  and `IoMssql` passes its config through unchanged
- Add a helper for that config instead of new connection code
- Split what a database owner may do from what needs an admin

## `entraCfg`

- `entraCfg({ server, database, clientId?, port? })` returns an `mssql`
  config with `azure-active-directory-default`
- The connection is encrypted and the certificate of the server is
  checked; the port is 1433 unless given
- With `clientId`, the token is taken for that user-assigned managed
  identity; without it, from the environment, e.g. `AZURE_CLIENT_ID` of a
  workload identity

## `DbBasics.prepareDb`

- `prepareDb(config, dbName, schemaName)` creates the schemas `main` and
  `schemaName` when missing and installs the stored procedures `IoMssql`
  needs
- It creates no database and no login, so the role `db_owner` of that
  database is enough; running it again changes nothing
- A test proves it: a user who owns a fresh database but may not create
  one prepares it, then an `IoMssql` creates a table in it and reads its
  content type

## Result

- 180 tests pass against SQL Server 2019, coverage stays at 100 %
- README.public.md describes installing and using the package, both
  ways of preparing a database, and the Entra sign-in

## Open Points

- The sign-in against Azure SQL itself needs an identity and a network
  path to the server, so no test of this repo covers it
