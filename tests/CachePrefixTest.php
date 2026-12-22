<?php

namespace DreamFactory\Core\Snowflake\Tests;

use DreamFactory\Core\Snowflake\Services\SnowflakeDb;
use PHPUnit\Framework\TestCase;

/**
 * Metadata cache prefix of a Snowflake service: one per combination of the settings that decide which
 * objects a connection sees.
 */
class CachePrefixTest extends TestCase
{
    private const CONFIG = [
        'hostname'  => 'cfg.example.test',
        'account'   => 'cfgacct',
        'username'  => 'cfguser',
        'password'  => 'cfgpass',
        'database'  => 'CFGDB',
        'schema'    => 'PUBLIC',
        'warehouse' => 'CFGWH',
        'role'      => 'CFGROLE',
    ];

    private function prefix(array $changes = []): string
    {
        $method = new \ReflectionMethod(SnowflakeDb::class, 'cachePrefixFor');

        return $method->invoke(null, array_merge(self::CONFIG, $changes));
    }

    public function testSameSettingsShareThePrefix(): void
    {
        $this->assertSame($this->prefix(), $this->prefix());
        $this->assertStringEndsWith(':', $this->prefix());
    }

    public function testSettingsThatChangeWhatTheConnectionSeesChangeThePrefix(): void
    {
        $prefixes = [$this->prefix()];
        foreach (['hostname', 'account', 'database', 'schema', 'role', 'username'] as $field) {
            $prefixes[] = $this->prefix([$field => 'OTHER']);
        }

        $this->assertCount(count($prefixes), array_unique($prefixes));
    }

    public function testValuesAreKeptApart(): void
    {
        $this->assertNotSame(
            $this->prefix(['database' => 'AB', 'schema' => 'C']),
            $this->prefix(['database' => 'A', 'schema' => 'BC'])
        );
        $this->assertNotSame(
            $this->prefix(['role' => 'R', 'username' => 'U']),
            $this->prefix(['role' => 'RU', 'username' => ''])
        );
    }

    public function testWarehouseAndPasswordDoNotChangeThePrefix(): void
    {
        $this->assertSame($this->prefix(), $this->prefix(['warehouse' => 'OTHERWH', 'password' => 'otherpass']));
    }
}
