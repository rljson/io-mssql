// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { describe, expect, it } from 'vitest';

import { entraCfg, exampleEntraCfg } from '../src/entra-cfg.ts';

describe('entraCfg', () => {
  it('signs in with the default Azure credential, encrypted', () => {
    const cfg = entraCfg({
      server: 'myserver.database.windows.net',
      database: 'mydb',
    });
    expect(cfg).toEqual({
      server: 'myserver.database.windows.net',
      database: 'mydb',
      port: 1433,
      options: { encrypt: true, trustServerCertificate: false },
      authentication: { type: 'azure-active-directory-default', options: {} },
    });
    expect(cfg.user).toBeUndefined();
    expect(cfg.password).toBeUndefined();
  });

  it('names the client ID of a managed identity and a port', () => {
    const cfg = entraCfg({
      server: 's',
      database: 'd',
      clientId: '11111111-2222-3333-4444-555555555555',
      port: 1444,
    });
    expect(cfg.port).toBe(1444);
    expect(cfg.authentication).toEqual({
      type: 'azure-active-directory-default',
      options: { clientId: '11111111-2222-3333-4444-555555555555' },
    });
  });

  it('has an example', () => {
    const cfg = exampleEntraCfg();
    expect(cfg.server).toBe('example.database.windows.net');
    expect(cfg.database).toBe('example-db');
    expect(cfg.authentication?.type).toBe('azure-active-directory-default');
  });
});
