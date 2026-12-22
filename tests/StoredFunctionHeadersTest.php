<?php

namespace DreamFactory\Core\Snowflake\Tests;

use DreamFactory\Core\Database\Components\Schema;
use DreamFactory\Core\Exceptions\BadRequestException;
use DreamFactory\Core\Exceptions\ForbiddenException;
use DreamFactory\Core\Exceptions\NotFoundException;
use DreamFactory\Core\Snowflake\Database\Schema\SnowflakeFunctionSchema;
use DreamFactory\Core\Snowflake\Database\Schema\SnowflakeSchema;
use DreamFactory\Core\Snowflake\Resources\SnowflakeStoredFunction;
use DreamFactory\Core\Snowflake\Services\SnowflakeDb;
use PHPUnit\Framework\TestCase;

/**
 * _func calls with the X-Database-Name and X-Schema-Name headers: header values are identifiers, the
 * schema is the service's own or listed in function_schemas, and the function exists in the catalog.
 */
class StoredFunctionHeadersTest extends TestCase
{
    /** @var object Connection stand-in: answers catalog lookups for the functions in $catalog */
    private object $conn;

    private SnowflakeDb $service;

    public static function setUpBeforeClass(): void
    {
        parent::setUpBeforeClass();
        if (!class_exists('Arr', false)) {
            class_alias(\Illuminate\Support\Arr::class, 'Arr');
        }
    }

    protected function setUp(): void
    {
        $this->conn = new class {
            public array $calls = [];
            /** @var string[] DATABASE.SCHEMA.NAME of the functions the catalog lists */
            public array $catalog = [];

            public function select($query, $bindings = [])
            {
                $this->calls[] = [preg_replace('/\s+/', ' ', trim($query)), $bindings];
                $database = preg_match('/FROM "([^"]*)"\.INFORMATION_SCHEMA/', $query, $m) ? $m[1] : 'CFGDB';
                $key = $database . '.' . ($bindings[':schema'] ?? '') . '.' . ($bindings[':name'] ?? '');

                return in_array($key, $this->catalog, true)
                    ? [['ARGUMENT_SIGNATURE' => '(VALUE VARCHAR)', 'DATA_TYPE' => 'VARCHAR']]
                    : [];
            }
        };

        $schema = (new \ReflectionClass(SnowflakeSchema::class))->newInstanceWithoutConstructor();
        (new \ReflectionProperty(Schema::class, 'connection'))->setValue($schema, $this->conn);

        $this->service = $this->makeService($schema, ['database' => 'CFGDB', 'schema' => 'PUBLIC']);
    }

    private function makeService(SnowflakeSchema $schema, array $config): SnowflakeDb
    {
        return new class($schema, $config) extends SnowflakeDb {
            public array $cache = [];

            public function __construct($schema, $config)
            {
                $this->schema = $schema;
                $this->config = $config;
                $this->userSchema = $config['schema'] ?? null;
            }

            public function __destruct()
            {
            }

            public function getFromCache($key, $default = null)
            {
                return $this->cache[$key] ?? $default;
            }

            public function addToCache($key, $value, $forever = false)
            {
                $this->cache[$key] = $value;
            }
        };
    }

    private function getFunction(string $name, array $headers)
    {
        $resource = (new \ReflectionClass(SnowflakeStoredFunction::class))->newInstanceWithoutConstructor();
        (new \ReflectionProperty($resource, 'parent'))->setValue($resource, $this->service);
        (new \ReflectionProperty($resource, 'request'))->setValue($resource, new class($headers) {
            public function __construct(private array $headers)
            {
            }

            public function getHeader($key = null, $default = null)
            {
                return $this->headers[$key] ?? $default;
            }
        });

        return (new \ReflectionMethod(SnowflakeStoredFunction::class, 'getFunction'))->invoke($resource, $name);
    }

    private function configure(array $config): void
    {
        $schema = (new \ReflectionProperty(SnowflakeDb::class, 'schema'))->getValue($this->service);
        $this->service = $this->makeService($schema, $config);
    }

    public function testListedSchemaFunctionIsLoadedAndCached(): void
    {
        $this->configure(['database' => 'CFGDB', 'schema' => 'PUBLIC', 'function_schemas' => 'SHARED.UTIL']);
        $this->conn->catalog = ['SHARED.UTIL.MASK_EMAIL'];

        $function = $this->getFunction('MASK_EMAIL', ['X-Database-Name' => 'SHARED', 'X-Schema-Name' => 'UTIL']);

        $this->assertInstanceOf(SnowflakeFunctionSchema::class, $function);
        $this->assertSame('"SHARED"."UTIL"."MASK_EMAIL"', $function->quotedName);
        $this->assertTrue($function->foundInCatalog);
        $this->assertArrayHasKey('function:mask_email:shared:util', $this->service->cache);
    }

    public function testDatabaseAndSchemaInOneHeader(): void
    {
        $this->configure(['database' => 'CFGDB', 'schema' => 'PUBLIC', 'function_schemas' => 'shared.util']);
        $this->conn->catalog = ['SHARED.UTIL.MASK_EMAIL'];

        $function = $this->getFunction('MASK_EMAIL', ['X-Schema-Name' => 'SHARED.UTIL']);

        $this->assertSame('SHARED', $function->databaseName);
        $this->assertSame('UTIL', $function->schemaName);
    }

    public function testServiceSchemaNeedsNoListing(): void
    {
        $this->conn->catalog = ['CFGDB.PUBLIC.FORMAT_NAME'];

        $function = $this->getFunction('FORMAT_NAME', ['X-Schema-Name' => 'PUBLIC']);
        $this->assertSame('"PUBLIC"."FORMAT_NAME"', $function->quotedName);

        $function = $this->getFunction('FORMAT_NAME', ['X-Database-Name' => 'CFGDB']);
        $this->assertSame('"CFGDB"."PUBLIC"."FORMAT_NAME"', $function->quotedName);
    }

    public function testUnlistedSchemaIsRefused(): void
    {
        $this->conn->catalog = ['OTHERDB.PUBLIC.FORMAT_NAME'];

        try {
            $this->getFunction('FORMAT_NAME', ['X-Database-Name' => 'OTHERDB', 'X-Schema-Name' => 'PUBLIC']);
            $this->fail('expected 403');
        } catch (ForbiddenException $ex) {
            $this->assertStringContainsString('Function Schemas', $ex->getMessage());
        }
        $this->assertSame([], $this->conn->calls, 'nothing is sent to the database');
    }

    public function testListedSchemaOnlyMatchesItsDatabase(): void
    {
        $this->configure(['database' => 'CFGDB', 'schema' => 'PUBLIC', 'function_schemas' => 'UTIL']);
        $this->conn->catalog = ['CFGDB.UTIL.F1', 'OTHERDB.UTIL.F1'];

        $this->assertSame('"UTIL"."F1"', $this->getFunction('F1', ['X-Schema-Name' => 'UTIL'])->quotedName);

        $this->expectException(ForbiddenException::class);
        $this->getFunction('F1', ['X-Database-Name' => 'OTHERDB', 'X-Schema-Name' => 'UTIL']);
    }

    public function testFunctionMissingFromTheCatalogIsNotFound(): void
    {
        $this->configure(['database' => 'CFGDB', 'schema' => 'PUBLIC', 'function_schemas' => 'SHARED.UTIL']);

        try {
            $this->getFunction('NOT_THERE', ['X-Database-Name' => 'SHARED', 'X-Schema-Name' => 'UTIL']);
            $this->fail('expected 404');
        } catch (NotFoundException $ex) {
            $this->assertSame([], $this->service->cache, 'a missing function is not cached');
        }
    }

    public function testCortexFunctionsAreCalledByName(): void
    {
        $this->configure(['database' => 'CFGDB', 'schema' => 'PUBLIC', 'function_schemas' => 'SNOWFLAKE.CORTEX']);

        $function = $this->getFunction('COMPLETE', ['X-Database-Name' => 'SNOWFLAKE', 'X-Schema-Name' => 'CORTEX']);
        $again = $this->getFunction('COMPLETE', ['X-Schema-Name' => 'SNOWFLAKE.CORTEX']);

        $this->assertSame('"SNOWFLAKE"."CORTEX"."COMPLETE"', $function->quotedName);
        $this->assertSame('"SNOWFLAKE"."CORTEX"."COMPLETE"', $again->quotedName);
        $this->assertTrue($function->discoveryCompleted);
        $this->assertSame([], $this->conn->calls, 'no catalog lookup is made');
        $this->assertSame([], $this->service->cache, 'nothing to cache');
    }

    public static function nonIdentifierHeaders(): array
    {
        return [
            'schema with quote'   => ['F1', ['X-Schema-Name' => 'Sales "2026"']],
            'schema with space'   => ['F1', ['X-Schema-Name' => 'Sales Data']],
            'database with quote' => ['F1', ['X-Database-Name' => 'Shared "db"', 'X-Schema-Name' => 'UTIL']],
            'three part schema'   => ['F1', ['X-Schema-Name' => 'A.B.C']],
            'function name'       => ['format name', ['X-Schema-Name' => 'PUBLIC']],
            'function name with line break' => ["COMPLETE\n", ['X-Schema-Name' => 'PUBLIC']],
            'schema with line break'        => ['F1', ['X-Schema-Name' => "PUBLIC\n"]],
        ];
    }

    #[\PHPUnit\Framework\Attributes\DataProvider('nonIdentifierHeaders')]
    public function testHeaderValuesMustBeIdentifiers(string $name, array $headers): void
    {
        try {
            $this->getFunction($name, $headers);
            $this->fail('expected 400');
        } catch (BadRequestException $ex) {
            $this->assertStringContainsString('Snowflake identifier', $ex->getMessage());
        }
        $this->assertSame([], $this->conn->calls, 'nothing is sent to the database');
    }

    public function testAllowsFunctionSchema(): void
    {
        $this->configure(['database' => 'CFGDB', 'schema' => 'PUBLIC', 'function_schemas' => 'snowflake.cortex, UTIL']);

        $this->assertTrue($this->service->allowsFunctionSchema(null, 'PUBLIC'));
        $this->assertTrue($this->service->allowsFunctionSchema('CFGDB', 'PUBLIC'));
        $this->assertTrue($this->service->allowsFunctionSchema('SNOWFLAKE', 'CORTEX'));
        $this->assertTrue($this->service->allowsFunctionSchema('snowflake', 'cortex'));
        $this->assertTrue($this->service->allowsFunctionSchema('', 'UTIL'));
        $this->assertFalse($this->service->allowsFunctionSchema('Snowflake', 'Cortex'));
        $this->assertFalse($this->service->allowsFunctionSchema('SNOWFLAKE', 'PUBLIC'));
        $this->assertFalse($this->service->allowsFunctionSchema('OTHERDB', 'UTIL'));
        $this->assertFalse($this->service->allowsFunctionSchema(null, 'OTHER'));
    }
}
