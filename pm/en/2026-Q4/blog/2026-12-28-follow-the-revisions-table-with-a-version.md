<!--
@license
Copyright (c) rljson

Use of this source code is governed by terms that can be
found in the LICENSE file in the root of this package.
-->

# Follow the revisions table with a version

## Motivation

- The `revisions` table every store creates has the new optional column
  `version`. This store has to create it, and to add it to databases that
  exist already.

## Strategy

- Change no code here: the store takes its tables from `@rljson/io` and adds
  missing columns when it opens.
- Prove it with the conformance tests of `@rljson/io`.

## Goldens

- The expected table definitions hold the column `version` now.
- The tests themselves come from `@rljson/io` and are the same for every
  store.
- pnpm reads the overrides from `pnpm-workspace.yaml`. The one for
  `eslint-plugin-tsdoc` moved there from `package.json`, because pnpm ignored
  the file otherwise.

## Dependency updates

- `@rljson/io` defines `version` as a number: the version of the successor of
  a revision. Rows without it stay valid.

## Result

- New SQL Server databases have the column, and older ones get it when they are
  opened. Their rows stay as they are.
