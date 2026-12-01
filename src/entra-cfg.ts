// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import sql from 'mssql';

// #############################################################################
/**
 * Where and as whom to sign in with Microsoft Entra ID
 */
export interface EntraCfgOptions {
  /** Host name of the server, e.g. `myserver.database.windows.net` */
  readonly server: string;

  /** The existing database to work in */
  readonly database: string;

  /**
   * Client ID of a user-assigned managed identity. Without it, the
   * identity is taken from the environment, e.g. `AZURE_CLIENT_ID` of a
   * workload identity.
   */
  readonly clientId?: string;

  /** TCP port of the server; 1433 by default */
  readonly port?: number;
}

// .............................................................................
/**
 * Returns the connection config that signs in with Microsoft Entra ID
 * instead of a password. The token comes from the default Azure
 * credential chain: a workload identity, a managed identity, environment
 * variables or a signed-in Azure CLI. The connection is encrypted and
 * the certificate of the server is checked.
 * @param options - Server, database and, optionally, identity and port
 * @returns The config for `IoMssql` and `DbBasics`
 */
export const entraCfg = (options: EntraCfgOptions): sql.config => ({
  server: options.server,
  database: options.database,
  port: options.port ?? 1433,
  options: {
    encrypt: true,
    trustServerCertificate: false,
  },
  authentication: {
    type: 'azure-active-directory-default',
    options: options.clientId ? { clientId: options.clientId } : {},
  },
});

// .............................................................................
/**
 * An example config, for test purposes
 */
export const exampleEntraCfg = (): sql.config =>
  entraCfg({
    server: 'example.database.windows.net',
    database: 'example-db',
    clientId: '00000000-0000-0000-0000-000000000000',
  });
