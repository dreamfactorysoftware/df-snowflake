<?php

namespace DreamFactory\Core\Snowflake\Models;

use DreamFactory\Core\Exceptions\BadRequestException;
use DreamFactory\Core\Snowflake\Services\SnowflakeDb;
use DreamFactory\Core\SqlDb\Models\BaseSqlDbConfig;

/**
 * SnowflakeDbConfig
 *
 */
class SnowflakeDbConfig extends BaseSqlDbConfig
{
    protected $appends = ['hostname', 'account', 'username', 'password', 'key', 'passcode', 'database', 'warehouse', 'schema', 'role', 'request_overrides', 'function_schemas'];

    protected $encrypted = ['username', 'password', 'key', 'passcode'];

    protected $protected = ['password'];

    /**
     * {@inheritdoc}
     */
    public function validate($data, $throwException = true)
    {
        $config = [];
        foreach (array_merge(SnowflakeDb::CONNECTION_STRING_FIELDS, ['key']) as $field) {
            // connection values, with the key file decrypted
            $config[$field] = $this->getAttributeFromArray($field);
        }
        SnowflakeDb::checkConfigAvailable($config, true);

        return parent::validate($data, $throwException);
    }

    protected function getConnectionFields()
    {
        return ['hostname', 'account', 'username', 'password', 'key', 'passcode', 'database', 'warehouse', 'schema', 'role', 'request_overrides', 'function_schemas'];
    }

    public static function getDriverName()
    {
        return 'snowflake';
    }


    public static function getDefaultConnectionInfo()
    {
        $defaults = [
            [
                'name' => 'hostname',
                'label' => 'Hostname',
                'type' => 'string',
                'description' => 'Snowflake hostname, This can be alternative snowflake hostname (Optional).'
            ],
            [
                'name' => 'account',
                'label' => 'Account',
                'type' => 'string',
                'description' => 'Your Snowflake account name (<a href="https://docs.snowflake.com/en/user-guide/connecting.html#your-snowflake-account-name">doc</a>).'
            ],
            [
                'name' => 'username',
                'label' => 'Username',
                'type' => 'string',
                'description' => 'The name of the snowflake account user. This can be a lookup key.'
            ],
            [
                'name' => 'key',
                'label' => 'Private Key File',
                'type' => 'file_certificate_api',
                'description' => 'Specifies the path to the private key file for key pair authentication. ' .
                    'When using key pair authentication, select an existing key file from a file service or upload a new one. ' .
                    'For information on creating key pairs, see <a href="https://docs.snowflake.com/en/user-guide/key-pair-auth" target="_blank">Snowflake Key Pair Authentication</a>.'
            ],
            [
                'name' => 'password',
                'label' => 'Password',
                'type' => 'password',
                'description' => 'The password for the snowflake account user. This can be a lookup key. ' .
                    'If you are using key pair authentication, leave this blank.'
            ],
            [
                'name' => 'passcode',
                'label' => 'Private Key Passphrase',
                'type' => 'password',
                'description' => 'If your private key file is encrypted, specify the passphrase here. ' .
                    'Leave blank if your private key is not encrypted.'
            ],
            [
                'name' => 'role',
                'label' => 'Role',
                'type' => 'string',
                'description' => 'User\'s role.'
            ],
            [
                'name' => 'database',
                'label' => 'Database',
                'type' => 'string',
                'description' => 'The name of the database to connect to on the given server. This can be a lookup key.'
            ],
            [
                'name' => 'warehouse',
                'label' => 'Warehouse',
                'type' => 'string',
                'description' => 'The name of the warehouse your database uses.'
            ],
            [
                'name' => 'schema',
                'label' => 'Schema',
                'type' => 'string',
                'description' => 'Leave blank to work with the default schema ' .
                    'or type in a specific schema to use for this service.'
            ],
            [
                'name' => 'request_overrides',
                'label' => 'Request Overrides',
                'type' => 'multi_picklist',
                'columns' => 3,
                'legend' => 'Settings a request can choose',
                'description' => 'Connection settings that a request can choose, with a header or query parameter ' .
                    'of the same name (for example a "warehouse" header). Leave empty to always connect with the ' .
                    'settings above. Database, schema, warehouse and role values must be Snowflake identifiers ' .
                    '(letters, digits, _ and $). Username and Password: a request sends both "username" and ' .
                    '"password" headers and the service signs in with them in place of the configured user and key. ' .
                    'Hostname, account and the private key always come from the settings above.',
                'values' => [
                    ['label' => 'Database', 'name' => 'database'],
                    ['label' => 'Schema', 'name' => 'schema'],
                    ['label' => 'Warehouse', 'name' => 'warehouse'],
                    ['label' => 'Role', 'name' => 'role'],
                    ['label' => 'Username and Password', 'name' => 'credentials'],
                ],
            ],
            [
                'name' => 'function_schemas',
                'label' => 'Function Schemas',
                'type' => 'string',
                'description' => 'Other schemas whose functions can be called on _func with the X-Database-Name and ' .
                    'X-Schema-Name headers, as a comma-separated list of DATABASE.SCHEMA (for example ' .
                    'SNOWFLAKE.CORTEX for Snowflake Cortex functions). Leave empty to call only the functions ' .
                    'of the schema above.'
            ]
        ];
        return $defaults;
    }

    /** {@inheritdoc} */
    public static function getConfigSchema()
    {
        $schema = parent::getConfigSchema();
        $cacheTtl = array_pop($schema);
        $cacheEnabled = array_pop($schema);
        $maxRecords = array_pop($schema);
        $upserts = array_pop($schema);
        array_pop($schema);                 // Remove statement
        array_pop($schema);                 // Remove attributes
        array_pop($schema);                 // Remove options
        array_push($schema, $upserts);      // Restore upsert
        array_push($schema, $maxRecords);   // Restore max_records
        array_push($schema, $cacheEnabled); // Restore cache enabled
        array_push($schema, $cacheTtl);     // Restore cache TTL

        return $schema;
    }
}