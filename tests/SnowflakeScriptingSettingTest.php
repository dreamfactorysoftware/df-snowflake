<?php

namespace DreamFactory\Core\Snowflake\Tests;

use DreamFactory\Core\Exceptions\ServiceUnavailableException;
use DreamFactory\Core\Snowflake\Models\SnowflakeDbConfig;
use DreamFactory\Core\Snowflake\Services\SnowflakeDb;
use Illuminate\Config\Repository;
use Illuminate\Container\Container;
use Illuminate\Encryption\Encrypter;
use Illuminate\Foundation\Application;
use Illuminate\Support\Facades\Crypt;
use Illuminate\Support\Facades\Facade;
use PHPUnit\Framework\TestCase;

/**
 * Snowflake connection values and private key files while DF_SCRIPTING_DISABLE turns off all scripting.
 */
class SnowflakeScriptingSettingTest extends TestCase
{
    /** @var Container|null */
    protected $previous;

    /** @var string */
    protected $dir;

    protected function setUp(): void
    {
        parent::setUp();

        $this->dir = sys_get_temp_dir() . '/df-snowflake-setting-' . bin2hex(random_bytes(4));
        mkdir($this->dir . '/storage/app/keys', 0777, true);
        mkdir($this->dir . '/outside');
        foreach (['storage/app/keys/rsa_key.p8', 'outside/rsa_key.p8'] as $file) {
            file_put_contents($this->dir . '/' . $file, "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n");
        }
        symlink($this->dir . '/outside/rsa_key.p8', $this->dir . '/storage/app/keys/link.p8');

        $this->previous = Container::getInstance();
        $app = new Application($this->dir);
        Container::setInstance($app);
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication($app);
        $app->instance('config', new Repository(['df' => ['scripting' => ['disable' => null]]]));
        $app->instance('encrypter', new Encrypter(random_bytes(32), 'aes-256-cbc'));
        if (!class_exists('Crypt')) {
            class_alias(Crypt::class, 'Crypt');
        }
    }

    protected function tearDown(): void
    {
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication(null);
        Container::setInstance($this->previous);
        foreach (['storage/app/keys/link.p8', 'storage/app/keys/rsa_key.p8', 'outside/rsa_key.p8'] as $file) {
            @unlink($this->dir . '/' . $file);
        }
        foreach (['storage/app/keys', 'storage/app', 'storage', 'outside', ''] as $folder) {
            @rmdir($this->dir . '/' . $folder);
        }

        parent::tearDown();
    }

    protected static function config(array $values = [])
    {
        return $values + [
                'account'   => 'xy12345.us-east-1',
                'username'  => 'reports',
                'database'  => 'SALES',
                'schema'    => 'PUBLIC',
                'warehouse' => 'COMPUTE_WH',
                'role'      => 'ANALYST',
            ];
    }

    protected function model(array $config)
    {
        $model = new SnowflakeDbConfig();
        foreach ($config as $field => $value) {
            $model->setAttribute($field, $value);
        }

        return $model;
    }

    protected function assertRefused(array $config, string $message)
    {
        $model = $this->model($config);
        try {
            $model->validate($model->getAttributes());
            $this->fail('refused on save: ' . json_encode($config));
        } catch (ServiceUnavailableException $ex) {
            $this->assertSame($message, $ex->getMessage());
            $this->assertSame(503, $ex->getStatusCode());
        }
        try {
            SnowflakeDb::checkConfigAvailable($config);
            $this->fail('refused on connect: ' . json_encode($config));
        } catch (ServiceUnavailableException $ex) {
            $this->assertSame($message, $ex->getMessage());
        }
    }

    public function testUnchangedWhenSettingIsNotAll()
    {
        foreach ([null, 'python', 'no'] as $setting) {
            config(['df.scripting.disable' => $setting]);
            $config = static::config(['role' => 'ANALYST;authenticator=oauth', 'key' => $this->dir . '/outside/rsa_key.p8']);
            $model = $this->model($config);
            $this->assertTrue($model->validate($model->getAttributes()));
            SnowflakeDb::checkConfigAvailable(static::config(['key' => ['tmp_name' => $this->dir . '/outside/rsa_key.p8']]));
        }
    }

    public function testRefusedWhenAllScriptingIsDisabled()
    {
        config(['df.scripting.disable' => 'all']);

        foreach ([
                     static::config(),
                     static::config(['hostname' => 'xy12345.privatelink.snowflakecomputing.com', 'password' => 'p;w=1']),
                     static::config(['key' => $this->dir . '/storage/app/keys/rsa_key.p8', 'passcode' => 'a;b=c']),
                     static::config(['key' => $this->dir . '/storage/app/keys/../keys/rsa_key.p8']),
                     static::config(['role' => '{role}', 'key' => '{snowflake_key}']),
                 ] as $config) {
            $model = $this->model($config);
            $this->assertTrue($model->validate($model->getAttributes()), json_encode($config));
        }

        foreach (SnowflakeDb::CONNECTION_STRING_FIELDS as $field) {
            $this->assertRefused(static::config([$field => 'X;authenticator=oauth']),
                "A Snowflake connection value ($field) with ';' is not available while all scripting is disabled " .
                'for this instance. Remove it from the value.');
        }

        $hint = ' is not available while all scripting is disabled for this instance. Upload the key file, or ' .
            'select a key file in ' . $this->dir . '/storage.';
        foreach ([$this->dir . '/outside/rsa_key.p8', $this->dir . '/storage/app/keys/link.p8',
                     $this->dir . '/storage/app/keys/missing.p8', $this->dir . '/storage/app/keys'] as $key) {
            $this->assertRefused(static::config(['key' => $key]),
                'A Snowflake private key file other than a file in the storage folder' . $hint);
        }
        $this->assertRefused(static::config(['key' => ['name' => 'rsa_key.p8', 'tmp_name' => $this->dir . '/outside/rsa_key.p8']]),
            'A Snowflake private key given as a file path (tmp_name)' . $hint);
    }
}
