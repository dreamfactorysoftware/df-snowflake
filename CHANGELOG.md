# Change Log
All notable changes to this project will be documented in this file.
This project adheres to [Semantic Versioning](http://semver.org/).

## [Unreleased]
### Changed
- Snowflake services connect with their configured settings. The new Request Overrides setting lets requests choose the database, schema, warehouse or role with a header or query parameter of the same name (Snowflake identifiers), or sign in with `username` and `password` headers. Hostname, account, private key and passphrase come from the service settings.
  Upgrade note: if clients choose the database, schema, warehouse or role with headers or query parameters, select the matching options under Request Overrides. Clients that send `username` and `password` need Username and Password selected and must send both as headers.
- Metadata is cached separately for each hostname, account, database, schema, role and user a connection uses.
- Functions in other databases and schemas (`X-Database-Name`, `X-Schema-Name`) can be called for the schemas listed in the new Function Schemas setting, for example `SNOWFLAKE.CORTEX`. Header values and function names are Snowflake identifiers, and functions missing from `INFORMATION_SCHEMA.FUNCTIONS` return 404.
  Upgrade note: to keep calling Cortex functions with these headers, add `SNOWFLAKE.CORTEX` to Function Schemas.
- Function parameter names are letters, digits and `_`, starting with a letter or `_`. Cortex function arguments leave out DreamFactory request options (`api_key`, `session_token`, `refresh`, `returns`) and connection setting names, so a GET call can authenticate with `?api_key=`.
- Names in generated statements are quoted with any double quote doubled, and schema names in key lookups are sent as bound values.
- Connection settings reach the driver as written, including `;`, and private key passphrases can contain `=` and `;`.
  Upgrade note: driver options added to a setting after a `;` (for example `;port=4566` in the hostname) are read as part of that setting's value; remove them.
- With `DF_SCRIPTING_DISABLE=all`, connection values with `;`, private key files outside the storage folder, and keys given as a file path (`key.tmp_name`) other than an upload are refused (503).

## [1.5.5] - 2026-11-18
- Table filters with unparenthesized AND/OR (for example `a='x' OR b='y'`) parse correctly.

## 1.0.0

df-snowflake created
