<!--
@license
Copyright (c) 2025 Rljson

Use of this source code is governed by terms that can be
found in the LICENSE file in the root of this package.
-->

# @rljson/io-mssql

An Rljson `Io` on Microsoft SQL Server: `IoMssql` creates tables from
table configs and writes and reads Rljson data, in a schema of its own.

## Install

```bash
pnpm add @rljson/io-mssql
```

## Use a database you own

`IoMssql` needs a schema to work in, the schema `main` and a few stored
procedures. `DbBasics.prepareDb` creates them in a database that exists
already. It creates no database and no login, so the role `db_owner` of
that database is enough, and running it again changes nothing:

```ts
import { DbBasics, IoMssql } from '@rljson/io-mssql';

await new DbBasics().prepareDb(config, 'mydb', 'myschema');

const io = new IoMssql(config, 'myschema');
await io.init();
await io.isReady();
```

## Sign in with Microsoft Entra ID

`entraCfg` returns a connection config that signs in with a token of
Microsoft Entra ID instead of a password. The token comes from the
default Azure credential chain: a workload identity, a managed identity,
the environment variables of a service principal, or a signed-in Azure
CLI. The connection is encrypted, and the certificate of the server is
checked.

```ts
import { DbBasics, entraCfg, IoMssql } from '@rljson/io-mssql';

const config = entraCfg({
  server: 'myserver.database.windows.net',
  database: 'mydb',
  // Optional: the client ID of a user-assigned managed identity;
  // without it, AZURE_CLIENT_ID of the environment is used
  clientId: '00000000-0000-0000-0000-000000000000',
});

await new DbBasics().prepareDb(config, 'mydb', 'myschema');
const io = new IoMssql(config, 'myschema');
await io.init();
```

The identity needs a user in the database, created by an Entra admin of
the server, e.g. with `CREATE USER [<name>] FROM EXTERNAL PROVIDER` and
the role `db_owner`.

## Create a database for tests

With an admin config such as `adminCfg`, `DbBasics.initDb` creates a
database, its schemas, a login with a password and its user, and
installs the procedures. `IoMssql.example(dbName)` does the same for a
random schema and login.
