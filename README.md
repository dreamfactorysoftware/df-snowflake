# df-snowflake
DreamFactory Snowflake Database Service

This code is governed by a commercial license. To use it, you must follow refer to the LICENSE file.


## Overview

DreamFactory is a secure, self-hosted enterprise data access platform that provides governed API access to any data source, connecting enterprise applications and on-prem LLMs with role-based access and identity passthrough.

## Configure Snowflake

To connect your Snowflake database to Dreamfactory, you will need to specify:

1) Hostname
An optional hostname that can be used as an alternative to the snowflake default hostname.
2) Account
Account is the [hostname + region](https://docs.snowflake.com/en/user-guide/intro-regions.html#specifying-region-information-in-your-account-hostname) information.  
You can just copy it from your snowflake database URL:  

![accountexample](https://img.in6k.com/screens/3caa9f72_2021.04.02.png)


3) Username
Username that you use to login to your snowflake account or any other user with access to the database.
4) Password
Password for your snowflake account (only if not using key pair authentication).
5) Database
Name of the database you want to connect to.
6) Warehouse
Name of the warehouse your database uses.
7) Schema (optional)
Schema of the database, PUBLIC by default.

Each setting reaches the Snowflake driver as one value, including any `;` or `=` in it. Driver options such as `port`, `protocol` or `proxy` can't be added to a setting after a `;`.

Upgrade note: if a service's hostname, account, database, schema, warehouse or role setting ends with driver options after a `;` (for example `;port=4566;protocol=https`), remove them; they are read as part of that setting's value.

## Request Overrides

A Snowflake service connects with the settings above for every request. To let a request choose some of them, select them under **Request Overrides** in the service settings:

| Option | Sent as | Value |
|---|---|---|
| Database | `database` header or query parameter | Snowflake identifier |
| Schema | `schema` header or query parameter | Snowflake identifier |
| Warehouse | `warehouse` header or query parameter | Snowflake identifier |
| Role | `role` header or query parameter | Snowflake identifier |
| Username and Password | `username` and `password` headers, both required | The service signs in with them in place of the configured user and private key |

- A Snowflake identifier here is up to 255 letters, digits, `_` and `$`, starting with a letter or `_`. Other values return 400.
- A header takes precedence over a query parameter of the same name.
- Hostname, account, private key and passphrase always come from the service settings.
- With Schema selected, the `schema` query parameter chooses the schema the request connects to.
- Values for options that are not selected have no effect. DreamFactory logs a warning that names them and the option to select. The `schema` query parameter is also a list option for tables, so the warning reports a `schema` header only.
- `username` and `password` are read from headers only, also when Username and Password is selected, and are used as sent: lookups such as `{name}` in them are not replaced.
- A request can choose any database, schema, warehouse or role that the configured Snowflake user can use. The service's role access rules in DreamFactory match table and function names in whichever database and schema the request connects to.
- Table and function metadata is cached separately for each hostname, account, database, schema, role and user.

Upgrade note: if your clients choose the database, schema, warehouse or role with headers or query parameters, select the matching options under Request Overrides. If they send `username` and `password`, select Username and Password and send both as headers. Hostname, account, key and passcode values in requests have no effect.

## Functions in Other Schemas

`_func/{name}` calls the functions of the service's schema. To call a function in another database or schema, send the `X-Database-Name` and `X-Schema-Name` headers (or `X-Schema-Name: DATABASE.SCHEMA`), and list that schema under **Function Schemas** in the service settings, as a comma-separated list of `DATABASE.SCHEMA` entries (or `SCHEMA` for a schema of the service's database). For Snowflake Cortex functions, list `SNOWFLAKE.CORTEX`.

- The header values and the function name must be Snowflake identifiers (400 otherwise).
- A database and schema that are not listed return 403.
- The function must be listed in that database's `INFORMATION_SCHEMA.FUNCTIONS` (404 otherwise). Functions in `SNOWFLAKE.CORTEX` are called by name.
- Cortex functions take their parameters from the request: `params` in the body, or the query parameters of a GET call. Parameter names are letters, digits and `_`, starting with a letter or `_`. Parameters named after DreamFactory request options (`api_key`, `session_token`, `refresh`, `returns`) or connection settings (`hostname`, `account`, `database`, `schema`, `warehouse`, `role`, `username`, `password`, `key`, `passcode`) are not passed to the function.
- The caller's role needs access to `_func/{name}`.

Upgrade note: to keep calling Cortex functions with these headers, add `SNOWFLAKE.CORTEX` to Function Schemas.

## Key Pair Authentication

DreamFactory supports Snowflake's key pair authentication method, which can be more secure than password-based authentication. To use key pair authentication:

1. Generate a key pair for Snowflake authentication:
   ```
   openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out rsa_key.p8
   openssl rsa -in rsa_key.p8 -pubout -out rsa_key.pub
   ```

2. In Snowflake, assign the public key to your user:
   ```sql
   ALTER USER <username> SET RSA_PUBLIC_KEY='<public_key_data>';
   ```
   Replace `<public_key_data>` with the contents of your public key (rsa_key.pub), ensuring all line breaks are removed.

3. In DreamFactory:
   - Specify your Snowflake account, username, and other connection details
   - Leave the password field blank
   - Upload your private key file (rsa_key.p8) in the "Private Key File" field
   - If your private key is encrypted, enter the passphrase in the "Private Key Passphrase" field

For more information about Snowflake key pair authentication, see the [official Snowflake documentation](https://docs.snowflake.com/en/user-guide/key-pair-auth).

## Turning off all scripting

With `DF_SCRIPTING_DISABLE=all` (or `true`, `1`, `yes`, `on`), a Snowflake service:

- does not accept `;` in the hostname, account, database, schema, warehouse or role, since `;` separates settings in
  the connection string;
- reads its private key only from a file in the storage folder, as selected or uploaded in the admin interface, and
  does not accept a key given as a file path (`key.tmp_name`) other than a file uploaded with the request.

Both are checked when the configuration is saved and when the service connects, and answer 503. With the setting
unset, or naming only some engines, Snowflake services work as before.
