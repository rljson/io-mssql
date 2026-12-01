<!--
@license
Copyright (c) rljson

Use of this source code is governed by terms that can be
found in the LICENSE file in the root of this package.
-->

# Mit Entra ID an einer bestehenden Datenbank anmelden

## Motivation

- Azure SQL Database kann nur Microsoft Entra ID erlauben: keine
  SQL-Logins, keine Passwörter. Ein Programm meldet sich dann mit einem
  Token seiner Identität an, z. B. einer Managed oder Workload Identity.
- `io-mssql` konnte nur bei null beginnen: `initDb` und
  `IoMssql.example` legen eine Datenbank und einen Login mit Passwort an.
  Das braucht Rechte auf Serverebene, die ein Datenbankbesitzer nicht hat,
  und ein Passwort, das Server mit nur Entra ablehnen.

## Strategie

- Prüfen, was der Treiber schon kann: `tedious` meldet sich mit
  `azure-active-directory-default` an, der Standardkette von
  Azure-Anmeldedaten, und `IoMssql` reicht seine Konfiguration
  unverändert weiter
- Eine Hilfe für diese Konfiguration statt neuen Verbindungscodes
- Trennen, was ein Datenbankbesitzer darf und was einen Admin braucht

## `entraCfg`

- `entraCfg({ server, database, clientId?, port? })` liefert eine
  `mssql`-Konfiguration mit `azure-active-directory-default`
- Die Verbindung ist verschlüsselt, und das Zertifikat des Servers wird
  geprüft; der Port ist 1433, wenn keiner angegeben ist
- Mit `clientId` wird das Token für diese benutzerzugewiesene Managed
  Identity geholt; ohne aus der Umgebung, z. B. `AZURE_CLIENT_ID` einer
  Workload Identity

## `DbBasics.prepareDb`

- `prepareDb(config, dbName, schemaName)` legt die Schemas `main` und
  `schemaName` an, wenn sie fehlen, und installiert die gespeicherten
  Prozeduren, die `IoMssql` braucht
- Es legt keine Datenbank und keinen Login an, daher genügt die Rolle
  `db_owner` dieser Datenbank; ein zweiter Lauf ändert nichts
- Ein Test zeigt es: ein Benutzer, dem eine neue Datenbank gehört, der
  aber keine anlegen darf, bereitet sie vor, danach legt ein `IoMssql`
  darin eine Tabelle an und liest ihren Inhaltstyp

## Ergebnis

- 180 Tests bestehen gegen SQL Server 2019, die Abdeckung bleibt bei
  100 %
- README.public.md beschreibt Installation und Nutzung des Pakets, beide
  Wege, eine Datenbank vorzubereiten, und die Entra-Anmeldung

## Offene Punkte

- Die Anmeldung an Azure SQL selbst braucht eine Identität und einen
  Netzweg zum Server, daher deckt sie kein Test dieses Repos ab
