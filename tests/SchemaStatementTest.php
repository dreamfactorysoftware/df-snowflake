<?php

namespace DreamFactory\Core\Snowflake\Tests;

use DreamFactory\Core\Database\Components\Schema;
use DreamFactory\Core\Enums\DbResourceTypes;
use DreamFactory\Core\Exceptions\BadRequestException;
use DreamFactory\Core\Snowflake\Database\Schema\SnowflakeFunctionSchema;
use DreamFactory\Core\Snowflake\Database\Schema\SnowflakeSchema;
use Illuminate\Container\Container;
use Illuminate\Support\Facades\Facade;
use PHPUnit\Framework\TestCase;

/**
 * Statements SnowflakeSchema builds from names: identifiers are quoted with embedded quotes doubled,
 * schema names in key lookups are bound values, and routine parameters are named placeholders.
 */
class SchemaStatementTest extends TestCase
{
    private SnowflakeSchema $schema;

    /** @var object Connection stand-in that records statements and bindings */
    private object $conn;

    public static function setUpBeforeClass(): void
    {
        parent::setUpBeforeClass();
        if (!class_exists('Arr', false)) {
            class_alias(\Illuminate\Support\Arr::class, 'Arr');
        }
        if (!class_exists('Log', false)) {
            class_alias(\Illuminate\Support\Facades\Log::class, 'Log');
        }
        // The schema writes debug log entries; give the Log facade a sink.
        $app = new Container();
        $app->instance('log', new class {
            public function __call($method, $args)
            {
            }
        });
        Facade::setFacadeApplication($app);
    }

    public static function tearDownAfterClass(): void
    {
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication(null);
        parent::tearDownAfterClass();
    }

    protected function setUp(): void
    {
        $this->conn = new class {
            public array $calls = [];
            public array $rows = [];

            public function select($query, $bindings = [])
            {
                $this->calls[] = [preg_replace('/\s+/', ' ', trim($query)), $bindings];

                return $this->rows;
            }

            public function statement($query, $bindings = [])
            {
                $this->calls[] = [preg_replace('/\s+/', ' ', trim($query)), $bindings];

                return true;
            }
        };
        $this->schema = (new \ReflectionClass(SnowflakeSchema::class))->newInstanceWithoutConstructor();
        $property = new \ReflectionProperty(Schema::class, 'connection');
        $property->setValue($this->schema, $this->conn);
    }

    private function invoke(string $method, array $args)
    {
        $reflection = new \ReflectionMethod(SnowflakeSchema::class, $method);

        return $reflection->invokeArgs($this->schema, $args);
    }

    public function testIdentifiersAreQuotedWithEmbeddedQuotesDoubled(): void
    {
        $this->assertSame('"PUBLIC"', $this->schema->quoteTableName('PUBLIC'));
        $this->assertSame('"SALES"."ORDERS"', $this->schema->quoteTableName('SALES.ORDERS'));
        $this->assertSame('"Sales ""2026"""', $this->schema->quoteTableName('Sales "2026"'));
        $this->assertSame('"ORDERS"."Unit ""cost"""', $this->schema->quoteColumnName('ORDERS.Unit "cost"'));
        $this->assertSame('"ORDERS".*', $this->schema->quoteColumnName('ORDERS.*'));
    }

    public function testShowStatementsQuoteTheSchemaName(): void
    {
        $this->invoke('getTableNames', ['Sales "2026"']);
        $this->invoke('getViewNames', ['Sales "2026"']);
        $this->invoke('getProcedureNames', ['Sales "2026"']);

        $this->assertSame(
            ['SHOW TABLES IN "Sales ""2026"""', 'SHOW VIEWS IN "Sales ""2026"""', 'SHOW PROCEDURES IN "Sales ""2026"""'],
            array_column($this->conn->calls, 0)
        );
    }

    public function testTableNamesQuoteBothParts(): void
    {
        $this->conn->rows = [['2026-01-01', 'Q1 "final"']];

        $tables = $this->invoke('getTableNames', ['PUBLIC']);

        $this->assertSame('"PUBLIC"."Q1 ""final"""', current($tables)->quotedName);
    }

    public function testTableConstraintsBindTheSchemaNames(): void
    {
        $this->invoke('getTableConstraints', [['PUBLIC', "O'Brien"]]);

        [$sql, $bindings] = end($this->conn->calls);
        $this->assertStringEndsWith('WHERE tc.constraint_schema IN (?, ?);', $sql);
        $this->assertSame(['PUBLIC', "O'Brien"], $bindings);
        $this->assertStringNotContainsString("O'Brien", $sql);
    }

    public function testTableConstraintsForOneSchemaName(): void
    {
        $this->invoke('getTableConstraints', ['PUBLIC']);

        [$sql, $bindings] = end($this->conn->calls);
        $this->assertStringEndsWith('WHERE tc.constraint_schema IN (?);', $sql);
        $this->assertSame(['PUBLIC'], $bindings);
    }

    public function testFunctionStatementQuotesEachNamePart(): void
    {
        $function = new SnowflakeFunctionSchema([
            'name' => 'F', 'resourceName' => 'F', 'schemaName' => 'Sales "2026"', 'databaseName' => 'DB',
        ]);
        $values = [];

        $sql = $this->invoke('getFunctionStatement', [$function, [], &$values]);

        $this->assertSame('SELECT "DB"."Sales ""2026"""."F"() AS "output"', $sql);
    }

    public function testDynamicParametersUseNamedPlaceholders(): void
    {
        $function = new SnowflakeFunctionSchema([
            'name' => 'COMPLETE', 'resourceName' => 'COMPLETE', 'schemaName' => 'CORTEX', 'databaseName' => 'SNOWFLAKE',
        ]);
        $params = $this->invoke('createDynamicParameterSchemas', [['model' => 'm1', 'prompt' => 'Hello', 'max_tokens' => 100]]);
        $values = [];

        $sql = $this->invoke('getFunctionStatement', [$function, $params, &$values]);

        $this->assertSame(
            'SELECT "SNOWFLAKE"."CORTEX"."COMPLETE"(:model, :prompt, :max_tokens) AS "output"',
            $sql
        );
    }

    public function testCortexArgumentsLeaveOutRequestOptions(): void
    {
        $function = new SnowflakeFunctionSchema([
            'name' => 'COMPLETE', 'resourceName' => 'COMPLETE', 'schemaName' => 'CORTEX', 'databaseName' => 'SNOWFLAKE',
        ]);
        $params = $this->invoke('createDynamicParameterSchemas', [[
            'api_key'       => 'app-key-value',
            'model'         => 'm1',
            'session_token' => 'token-value',
            'prompt'        => 'Hello',
            'returns'       => 'string',
            'Warehouse'     => 'WH',
        ]]);
        $values = [];

        $this->assertSame(['model', 'prompt'], array_keys($params));
        $this->assertSame([1, 2], [$params['model']->position, $params['prompt']->position]);
        $this->assertSame(
            'SELECT "SNOWFLAKE"."CORTEX"."COMPLETE"(:model, :prompt) AS "output"',
            $this->invoke('getFunctionStatement', [$function, $params, &$values])
        );

        $listFormat = $this->invoke('createDynamicParameterSchemas', [[
            ['name' => 'prompt', 'value' => 'Hello'],
            ['name' => 'session_token', 'value' => 'token-value'],
        ]]);
        $this->assertSame(['prompt'], array_keys($listFormat));
    }

    public function testParameterNamesMustBeIdentifiers(): void
    {
        $function = new SnowflakeFunctionSchema([
            'name' => 'COMPLETE', 'resourceName' => 'COMPLETE', 'schemaName' => 'CORTEX', 'databaseName' => 'SNOWFLAKE',
        ]);
        $params = $this->invoke('createDynamicParameterSchemas', [['model' => 'm1', 'first name' => 'Ada']]);
        $values = [];

        $this->expectException(BadRequestException::class);
        $this->expectExceptionMessage('Function parameter names must start with a letter or underscore');

        $this->invoke('getFunctionStatement', [$function, $params, &$values]);
    }

    public function testParameterNameEndingInLineBreakIsRefused(): void
    {
        $function = new SnowflakeFunctionSchema([
            'name' => 'COMPLETE', 'resourceName' => 'COMPLETE', 'schemaName' => 'CORTEX', 'databaseName' => 'SNOWFLAKE',
        ]);
        $params = $this->invoke('createDynamicParameterSchemas', [['model' => 'm1', "prompt\n" => 'Hello']]);
        $values = [];

        $this->expectException(BadRequestException::class);
        $this->expectExceptionMessage('Function parameter names must start with a letter or underscore');

        $this->invoke('getFunctionStatement', [$function, $params, &$values]);
    }

    public function testListFormatParameterNamesAreChecked(): void
    {
        $params = $this->invoke('createDynamicParameterSchemas', [[['name' => 'prompt', 'value' => 'x'], ['name' => 'max-tokens', 'value' => 5]]]);
        $values = [];

        $this->expectException(BadRequestException::class);

        $this->invoke('getRoutineParamString', [$params, &$values]);
    }

    public function testParameterNameRule(): void
    {
        foreach (['prompt', 'MAX_TOKENS', '_x1'] as $name) {
            $this->assertTrue(SnowflakeSchema::isParameterName($name), $name);
        }
        foreach (['', 'first name', 'max-tokens', '1st', 'a.b', 'a:b', 'a)', "prompt\n", "prompt\r\n", null, 5] as $name) {
            $this->assertFalse(SnowflakeSchema::isParameterName($name), var_export($name, true));
        }
    }

    public function testParameterLookupBindsNamesAndRecordsCatalogMatch(): void
    {
        $function = new SnowflakeFunctionSchema([
            'name' => 'MASK', 'resourceName' => 'MASK', 'schemaName' => 'UTIL', 'databaseName' => 'Shared "db"',
        ]);

        $this->schema->getResource(DbResourceTypes::TYPE_FUNCTION, $function);

        [$sql, $bindings] = end($this->conn->calls);
        $this->assertSame(
            'SELECT * FROM "Shared ""db""".INFORMATION_SCHEMA.FUNCTIONS WHERE FUNCTION_NAME = :name AND FUNCTION_SCHEMA = :schema',
            $sql
        );
        $this->assertSame([':name' => 'MASK', ':schema' => 'UTIL'], $bindings);
        $this->assertFalse($function->foundInCatalog);

        $this->conn->rows = [['ARGUMENT_SIGNATURE' => '(VALUE VARCHAR)', 'DATA_TYPE' => 'VARCHAR']];
        $this->schema->getResource(DbResourceTypes::TYPE_FUNCTION, $function);

        $this->assertTrue($function->foundInCatalog);
        $this->assertSame(['value'], array_keys($function->parameters));
    }
}
