<!--
@license
Copyright (c) 2025 Rljson

Use of this source code is governed by terms that can be
found in the LICENSE file in the root of this package.
-->

# Architecture

## Connections

All work goes through an `mssql` connection config. `adminCfg` signs in
with a password to a local server for tests. `entraCfg` signs in with a
token of Microsoft Entra ID through the `azure-active-directory-default`
authentication of `tedious`, which uses the default Azure credential
chain.

## Preparing a database

`IoMssql` expects its schema, the schema `main` and the procedures of
`db-procedures.ts` in its database:

- `DbBasics.initDb` creates the database, the schemas, a login and its
  user, and installs the procedures; it needs server-level rights
- `DbBasics.prepareDb` creates only the schemas and installs the
  procedures in a database that exists; the role `db_owner` is enough
