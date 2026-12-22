<?php

namespace DreamFactory\Core\Snowflake\Tests;

use DreamFactory\Core\Exceptions\BadRequestException;
use DreamFactory\Core\Snowflake\Components\RequestOverrides;
use Illuminate\Container\Container;
use Illuminate\Http\Request;
use Illuminate\Support\Facades\Facade;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Connection settings that requests can choose for a Snowflake service (request_overrides setting).
 */
class RequestOverridesTest extends TestCase
{
    private const CONFIG = [
        'hostname'  => 'cfg.example.test',
        'account'   => 'cfgacct',
        'username'  => 'cfguser',
        'password'  => 'cfgpass',
        'key'       => '/keys/cfg.p8',
        'passcode'  => 'cfgphrase',
        'database'  => 'CFGDB',
        'schema'    => 'PUBLIC',
        'warehouse' => 'CFGWH',
        'role'      => 'CFGROLE',
    ];

    private const ALL_VALUES = [
        'hostname'  => 'other.example.test',
        'account'   => 'otheracct',
        'username'  => 'otheruser',
        'password'  => 'otherpass',
        'key'       => '/keys/other.p8',
        'passcode'  => 'otherphrase',
        'database'  => 'OTHERDB',
        'schema'    => 'STAGING',
        'warehouse' => 'OTHERWH',
        'role'      => 'OTHERROLE',
    ];

    /** @var string[] Warning entries written through the Log facade */
    private array $warnings = [];

    public static function setUpBeforeClass(): void
    {
        parent::setUpBeforeClass();
        if (!class_exists('Log', false)) {
            class_alias(\Illuminate\Support\Facades\Log::class, 'Log');
        }
    }

    protected function setUp(): void
    {
        $this->warnings = [];
        $warnings = &$this->warnings;
        $app = new Container();
        $app->instance('log', new class($warnings) {
            public function __construct(private array &$warnings)
            {
            }

            public function warning($message)
            {
                $this->warnings[] = $message;
            }
        });
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication($app);
    }

    protected function tearDown(): void
    {
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication(null);
    }

    private function request(array $query = [], array $headers = [], ?string $routeService = null): Request
    {
        $server = [];
        foreach ($headers as $name => $value) {
            $server['HTTP_' . strtoupper(str_replace('-', '_', $name))] = $value;
        }

        $request = Request::create('/api/v2/sf/_table/DOCS', 'GET', $query, [], [], $server);
        if (null !== $routeService) {
            $route = new class($routeService) {
                public function __construct(private string $service)
                {
                }

                public function parameter($name)
                {
                    return ('service' === $name) ? $this->service : null;
                }
            };
            $request->setRouteResolver(fn () => $route);
        }

        return $request;
    }

    private function apply(array $config, Request $request): array
    {
        RequestOverrides::apply($config, $request, 'sf');

        return $config;
    }

    public function testServiceWithoutOverridesUsesConfiguredSettings(): void
    {
        $fromHeaders = $this->apply(self::CONFIG, $this->request([], self::ALL_VALUES));
        $fromQuery = $this->apply(self::CONFIG, $this->request(self::ALL_VALUES));

        $this->assertSame(self::CONFIG, $fromHeaders);
        $this->assertSame(self::CONFIG, $fromQuery);
    }

    public function testHostAccountAndKeyAlwaysComeFromTheServiceSettings(): void
    {
        $config = self::CONFIG + ['request_overrides' => ['hostname', 'account', 'key', 'passcode', 'database']];

        $out = $this->apply($config, $this->request(self::ALL_VALUES, self::ALL_VALUES));

        $this->assertSame('cfg.example.test', $out['hostname']);
        $this->assertSame('cfgacct', $out['account']);
        $this->assertSame('/keys/cfg.p8', $out['key']);
        $this->assertSame('cfgphrase', $out['passcode']);
        $this->assertSame('OTHERDB', $out['database']);
    }

    public function testAllowedSettingsComeFromHeaderOrQueryParameter(): void
    {
        $config = self::CONFIG + ['request_overrides' => ['schema', 'warehouse', 'role']];

        $out = $this->apply(
            $config,
            $this->request(['schema' => 'QUERYSCHEMA', 'warehouse' => 'QUERYWH'], ['schema' => 'HEADERSCHEMA', 'database' => 'OTHERDB'])
        );

        $this->assertSame('HEADERSCHEMA', $out['schema'], 'a header takes precedence over the query parameter');
        $this->assertSame('QUERYWH', $out['warehouse']);
        $this->assertSame('CFGROLE', $out['role'], 'not sent');
        $this->assertSame('CFGDB', $out['database'], 'not allowed for this service');
    }

    public function testSettingAcceptsCommaSeparatedNames(): void
    {
        $config = self::CONFIG + ['request_overrides' => ' Warehouse , role,unknown'];

        $this->assertSame(['warehouse', 'role'], RequestOverrides::allowed($config));

        $out = $this->apply($config, $this->request([], ['warehouse' => 'WH_2', 'role' => 'ANALYST$RO']));
        $this->assertSame('WH_2', $out['warehouse']);
        $this->assertSame('ANALYST$RO', $out['role']);
    }

    public static function nonIdentifierValues(): array
    {
        return [
            'space'      => ['Sales Data'],
            'hyphen'     => ['sales-2026'],
            'semicolon'  => ['Q1;Q2'],
            'quote'      => ['Sales"2026'],
            'dot'        => ['DB.PUBLIC'],
            'leading 9'  => ['9LIVES'],
            'too long'   => [str_repeat('A', 256)],
            'line break' => ["PUBLIC\n"],
            'line break and text' => ["PUBLIC\nX"],
        ];
    }

    #[DataProvider('nonIdentifierValues')]
    public function testAllowedValuesMustBeIdentifiers(string $value): void
    {
        $config = self::CONFIG + ['request_overrides' => ['schema']];

        $this->expectException(BadRequestException::class);
        $this->expectExceptionMessage("The 'schema' header or query parameter must be a Snowflake identifier");

        $this->apply($config, $this->request(['schema' => $value]));
    }

    public function testIdentifierRule(): void
    {
        foreach (['PUBLIC', 'sales_2026', '_x', 'A$B', str_repeat('A', 255)] as $value) {
            $this->assertTrue(RequestOverrides::isIdentifier($value), $value);
        }
        foreach (['', "PUBLIC\n", "PUBLIC\r\n", "\nPUBLIC", "PUBLIC\0", 'PUBLIC ', null, 5, ['PUBLIC']] as $value) {
            $this->assertFalse(RequestOverrides::isIdentifier($value), json_encode($value));
        }
    }

    public function testListValueIsRefused(): void
    {
        $config = self::CONFIG + ['request_overrides' => ['warehouse']];

        $this->expectException(BadRequestException::class);

        $this->apply($config, $this->request(['warehouse' => ['WH1', 'WH2']]));
    }

    public function testCredentialsReplaceTheConfiguredSignIn(): void
    {
        $config = self::CONFIG + ['request_overrides' => ['credentials']];

        $out = $this->apply($config, $this->request([], ['username' => 'reportuser', 'password' => 'report;pass=1']));

        $this->assertSame('reportuser', $out['username']);
        $this->assertSame('report;pass=1', $out['password']);
        $this->assertNull($out['key']);
        $this->assertNull($out['passcode']);
        $this->assertSame('cfg.example.test', $out['hostname']);
        $this->assertSame('cfgacct', $out['account']);
        $this->assertTrue($out[RequestOverrides::CREDENTIALS_FROM_REQUEST]);
    }

    public function testRequestCredentialsAreUsedAsSent(): void
    {
        $config = self::CONFIG + ['request_overrides' => ['credentials']];
        $requestConfig = $this->apply($config, $this->request([], ['username' => '{user.email}', 'password' => 'pw{app_value}']));

        // The service replaces lookups in its settings when it is created.
        $afterLookups = array_merge($requestConfig, ['username' => 'replaced', 'password' => 'replaced']);
        RequestOverrides::keepRequestCredentials($afterLookups, $requestConfig);

        $this->assertSame('{user.email}', $afterLookups['username']);
        $this->assertSame('pw{app_value}', $afterLookups['password']);
    }

    public function testConfiguredCredentialsKeepTheirLookups(): void
    {
        $requestConfig = $this->apply(self::CONFIG, $this->request([], ['username' => 'otheruser', 'password' => 'otherpass']));
        $this->assertArrayNotHasKey(RequestOverrides::CREDENTIALS_FROM_REQUEST, $requestConfig);

        $afterLookups = array_merge($requestConfig, ['username' => 'looked-up-user', 'password' => 'looked-up-pass']);
        RequestOverrides::keepRequestCredentials($afterLookups, $requestConfig);

        $this->assertSame('looked-up-user', $afterLookups['username']);
        $this->assertSame('looked-up-pass', $afterLookups['password']);
    }

    public function testCredentialsAreReadFromHeadersOnly(): void
    {
        $config = self::CONFIG + ['request_overrides' => ['credentials']];

        $out = $this->apply($config, $this->request(['username' => 'reportuser', 'password' => 'reportpass']));

        $this->assertSame(self::CONFIG, array_intersect_key($out, self::CONFIG));
    }

    public function testCredentialsNeedBothHeaders(): void
    {
        $config = self::CONFIG + ['request_overrides' => ['credentials']];

        $this->expectException(BadRequestException::class);
        $this->expectExceptionMessage('Send both the username and password headers');

        $this->apply($config, $this->request([], ['username' => 'reportuser']));
    }

    public function testValuesNotAppliedAreLoggedWithTheSettingToChange(): void
    {
        $config = self::CONFIG + ['request_overrides' => ['schema']];

        $this->apply($config, $this->request(['hostname' => 'other.example.test'], [
            'warehouse' => 'OTHERWH',
            'username'  => 'otheruser',
            'password'  => 'otherpass',
            'key'       => '/keys/other.p8',
            'schema'    => 'STAGING',
        ], 'sf'));

        $this->assertCount(1, $this->warnings);
        $this->assertSame(
            "Snowflake service 'sf' uses its configured connection settings and did not apply the request value(s) " .
            'for hostname, warehouse, username, password, key. To apply request values, select Warehouse, Username ' .
            "and Password under Request Overrides in the service's settings. Hostname, account, key and passcode " .
            "always come from the service's settings.",
            $this->warnings[0]
        );
    }

    public function testSchemaListOptionIsNotLogged(): void
    {
        $this->apply(self::CONFIG, $this->request(['schema' => 'STAGING'], [], 'sf'));
        $this->assertSame([], $this->warnings, 'the schema query parameter is also a table list option');

        $this->apply(self::CONFIG, $this->request([], ['schema' => 'STAGING'], 'sf'));
        $this->assertCount(1, $this->warnings);
        $this->assertStringContainsString('select Schema under Request Overrides', $this->warnings[0]);
    }

    public function testCredentialsInTheQueryStringPointToTheHeaders(): void
    {
        $config = self::CONFIG + ['request_overrides' => ['credentials']];

        $this->apply($config, $this->request(['username' => 'reportuser', 'password' => 'reportpass'], [], 'sf'));

        $this->assertCount(1, $this->warnings);
        $this->assertStringContainsString('for username, password.', $this->warnings[0]);
        $this->assertStringContainsString('read from the username and password headers only', $this->warnings[0]);
        $this->assertStringNotContainsString('Request Overrides', $this->warnings[0], 'the option is already selected');
    }

    public function testOtherServicesRequestsAreNotLogged(): void
    {
        $this->apply(self::CONFIG, $this->request([], ['warehouse' => 'OTHERWH'], 'otherservice'));
        $this->apply(self::CONFIG, $this->request([], ['warehouse' => 'OTHERWH']));

        $this->assertSame([], $this->warnings);
    }

    public function testFunctionSchemasList(): void
    {
        $this->assertSame([], RequestOverrides::functionSchemas(self::CONFIG));
        $this->assertSame(
            ['SNOWFLAKE.CORTEX', 'ANALYTICS'],
            RequestOverrides::functionSchemas(['function_schemas' => ' SNOWFLAKE.CORTEX, ,ANALYTICS '])
        );
    }
}
