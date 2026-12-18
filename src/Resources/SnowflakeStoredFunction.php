<?php

namespace DreamFactory\Core\Snowflake\Resources;

use DreamFactory\Core\Database\Schema\FunctionSchema;
use DreamFactory\Core\Exceptions\BadRequestException;
use DreamFactory\Core\Exceptions\ForbiddenException;
use DreamFactory\Core\Snowflake\Components\RequestOverrides;
use DreamFactory\Core\Snowflake\Database\Schema\SnowflakeFunctionSchema;
use DreamFactory\Core\Enums\DbResourceTypes;
use DreamFactory\Core\Exceptions\NotFoundException;
use DreamFactory\Core\SqlDb\Resources\StoredFunction;

class SnowflakeStoredFunction extends StoredFunction
{
    /**
     * Snowflake's built-in function library, called by name with parameters taken from the request.
     */
    const BUILT_IN_DATABASE = 'SNOWFLAKE';
    const BUILT_IN_SCHEMA = 'CORTEX';

    /**
     * @param string $name
     * @param bool $refresh
     * @return FunctionSchema
     * @throws \Exception
     */
    protected function getFunction($name, $refresh = false)
    {
        // Read database and schema from headers
        $databaseName = $this->request->getHeader('X-Database-Name');
        $schemaName = $this->request->getHeader('X-Schema-Name');

        if (empty($databaseName) && empty($schemaName)) {
            // Standard function calls use the functions discovered in the service's schema
            return parent::getFunction($name, $refresh);
        }

        // X-Schema-Name can also name the database, as DATABASE.SCHEMA
        if (empty($databaseName) && is_string($schemaName) && (1 === substr_count($schemaName, '.'))) {
            [$databaseName, $schemaName] = explode('.', $schemaName);
        }

        foreach (['X-Database-Name' => $databaseName, 'X-Schema-Name' => $schemaName] as $header => $value) {
            if (!empty($value) && !RequestOverrides::isIdentifier($value)) {
                throw new BadRequestException(
                    "The $header header must be a Snowflake identifier: up to 255 letters, digits, " .
                    'underscores and dollar signs, starting with a letter or underscore.'
                );
            }
        }
        if (!RequestOverrides::isIdentifier($name)) {
            throw new BadRequestException(
                'Functions called with the X-Database-Name or X-Schema-Name header must have a name that is a ' .
                'Snowflake identifier: letters, digits, underscores and dollar signs, starting with a letter or underscore.'
            );
        }

        // Use the service's schema if not specified in header
        if (empty($schemaName)) {
            $schemaName = $this->parent->getNamingSchema();
        }
        if (empty($schemaName)) {
            throw new BadRequestException('Send the X-Schema-Name header to call a function in another database.');
        }

        if (!$this->parent->allowsFunctionSchema($databaseName, $schemaName)) {
            $label = empty($databaseName) ? $schemaName : $databaseName . '.' . $schemaName;
            throw new ForbiddenException(
                "Functions in $label can't be called through this service. An administrator can list " .
                "this schema under Function Schemas in the service's settings."
            );
        }

        // Build cache key including headers for proper caching
        $cacheKey = 'function:' . strtolower($name);
        if (!empty($databaseName)) {
            $cacheKey .= ':' . strtolower($databaseName);
        }
        if (!empty($schemaName)) {
            $cacheKey .= ':' . strtolower($schemaName);
        }

        // Try to get from cache first
        if (!$refresh && null !== ($cached = $this->parent->getFromCache($cacheKey))) {
            return $cached;
        }

        // Create function schema with header-specified database/schema
        $settings = [
            'name' => $name,
            'resourceName' => $name,
            'schemaName' => $schemaName,
        ];

        if (!empty($databaseName)) {
            $settings['databaseName'] = $databaseName;
            if (!empty($schemaName)) {
                $settings['internalName'] = $databaseName . '.' . $schemaName . '.' . $name;
                $settings['quotedName'] = $this->parent->getSchema()->quoteTableName($databaseName) . '.' . $this->parent->getSchema()->quoteTableName($schemaName) . '.' . $this->parent->getSchema()->quoteTableName($name);
            } else {
                $settings['internalName'] = $databaseName . '.' . $name;
                $settings['quotedName'] = $this->parent->getSchema()->quoteTableName($databaseName) . '.' . $this->parent->getSchema()->quoteTableName($name);
            }
        } else {
            $settings['internalName'] = $schemaName . '.' . $name;
            $settings['quotedName'] = $this->parent->getSchema()->quoteTableName($schemaName) . '.' . $this->parent->getSchema()->quoteTableName($name);
        }

        $function = new SnowflakeFunctionSchema($settings);

        if (static::isBuiltInLibrary($databaseName, $schemaName)) {
            // Built-in library functions take their parameters from the request, so they are called by name.
            $function->discoveryCompleted = true;

            return $function;
        }

        // Load function parameters using the schema's getResource method
        $function = $this->parent->getSchema()->getResource(DbResourceTypes::TYPE_FUNCTION, $function);
        if (!$function || empty($function->foundInCatalog)) {
            throw new NotFoundException("Function '$name' does not exist in the specified database/schema.");
        }
        $function->discoveryCompleted = true;

        $this->parent->addToCache($cacheKey, $function, true);

        return $function;
    }

    /**
     * @param string|null $databaseName
     * @param string      $schemaName
     * @return bool
     */
    protected static function isBuiltInLibrary($databaseName, $schemaName)
    {
        return (static::BUILT_IN_DATABASE === $databaseName) && (static::BUILT_IN_SCHEMA === $schemaName);
    }
}
