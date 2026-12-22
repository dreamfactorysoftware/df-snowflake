<?php

namespace DreamFactory\Core\Snowflake\Tests;

use DreamFactory\Core\Snowflake\Database\Connectors\SnowflakeConnector;
use PHPUnit\Framework\TestCase;

/**
 * DSN built by SnowflakeConnector: every value is written as literal text (PDO reads ";;" as ";").
 */
class ConnectorDsnTest extends TestCase
{
    private function dsn(array $config): string
    {
        $method = new \ReflectionMethod(SnowflakeConnector::class, 'getDsn');

        return $method->invoke(new SnowflakeConnector(), $config);
    }

    /**
     * Splits a DSN the way PDO does: values end at a single ';', and ';;' stands for ';'.
     */
    private function parse(string $dsn): array
    {
        $body = substr($dsn, strlen('snowflake:'));
        $out = [];
        $i = 0;
        $len = strlen($body);
        while ($i < $len) {
            $eq = strpos($body, '=', $i);
            if (false === $eq) {
                break;
            }
            $name = substr($body, $i, $eq - $i);
            $value = '';
            $j = $eq + 1;
            while ($j < $len) {
                if (';' === $body[$j]) {
                    if (($j + 1 < $len) && (';' === $body[$j + 1])) {
                        $value .= ';';
                        $j += 2;
                        continue;
                    }
                    $j++;
                    break;
                }
                $value .= $body[$j++];
            }
            $out[$name] = $value;
            $i = $j;
        }

        return $out;
    }

    public function testPlainSettingsKeepTodaysDsn(): void
    {
        $dsn = $this->dsn([
            'hostname' => 'acct.privatelink.snowflakecomputing.com',
            'account' => 'acct',
            'database' => 'SALES',
            'schema' => 'PUBLIC',
            'warehouse' => 'COMPUTE_WH',
            'role' => 'ANALYST',
        ]);

        $this->assertSame(
            'snowflake:host=acct.privatelink.snowflakecomputing.com;account=acct;database=SALES;schema=PUBLIC;' .
            'warehouse=COMPUTE_WH;role=ANALYST;application=DreamFactory_DreamFactory;',
            $dsn
        );
    }

    public function testEveryValueStaysOneAttribute(): void
    {
        $config = [
            'hostname' => 'host;a',
            'account' => 'acct;b',
            'database' => 'db;c',
            'schema' => 'schema;d',
            'warehouse' => 'wh;e',
            'role' => 'role;f;',
        ];

        $parsed = $this->parse($this->dsn($config));

        $this->assertSame(
            ['host', 'account', 'database', 'schema', 'warehouse', 'role', 'application'],
            array_keys($parsed)
        );
        $this->assertSame('host;a', $parsed['host']);
        $this->assertSame('acct;b', $parsed['account']);
        $this->assertSame('db;c', $parsed['database']);
        $this->assertSame('schema;d', $parsed['schema']);
        $this->assertSame('wh;e', $parsed['warehouse']);
        $this->assertSame('role;f;', $parsed['role']);
    }

    public function testKeyFileAndPassphraseAreWrittenAsGiven(): void
    {
        $keyFile = tempnam(sys_get_temp_dir(), 'sfkey');
        try {
            $parsed = $this->parse($this->dsn([
                'account' => 'acct',
                'schema' => 'PUBLIC',
                'key' => $keyFile,
                'passcode' => 'ab=cd;ef',
            ]));
        } finally {
            @unlink($keyFile);
        }

        $this->assertSame('SNOWFLAKE_JWT', $parsed['authenticator']);
        $this->assertSame(realpath(dirname($keyFile)) . '/' . basename($keyFile), $parsed['priv_key_file']);
        $this->assertSame('ab=cd;ef', $parsed['priv_key_file_pwd']);
    }

    public function testSchemaIsRequired(): void
    {
        $this->expectException(\InvalidArgumentException::class);

        $this->dsn(['account' => 'acct']);
    }
}
