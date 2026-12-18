<?php

namespace DreamFactory\Core\Snowflake\Components;

use DreamFactory\Core\Exceptions\BadRequestException;
use Illuminate\Http\Request;

/**
 * Connection settings that a request can choose for a Snowflake service.
 *
 * A service connects with its configured settings. The service's request_overrides setting lists the
 * settings a request may choose instead, with a header or query parameter of the same name:
 * database, schema, warehouse and role (Snowflake identifiers), and credentials (both the username
 * and password headers). Hostname, account, key and passcode always come from the service settings.
 */
class RequestOverrides
{
    /**
     * Settings a request can choose by name, when the service allows them.
     */
    const IDENTIFIER_SETTINGS = ['database', 'schema', 'warehouse', 'role'];

    /**
     * Request override that covers the username and password headers together.
     */
    const CREDENTIALS = 'credentials';

    /**
     * Config key that marks the username and password as taken from the request headers.
     */
    const CREDENTIALS_FROM_REQUEST = 'credentials_from_request';

    /**
     * Connection settings recognized in requests, used to report the ones a service did not apply.
     */
    const RECOGNIZED = [
        'hostname',
        'account',
        'database',
        'schema',
        'warehouse',
        'username',
        'password',
        'key',
        'passcode',
        'role',
    ];

    /**
     * Unquoted Snowflake identifier: a letter or underscore, then letters, digits, underscores or dollar signs.
     * The whole value must match: \z matches only at the very end, so a value ending in a line break does not.
     */
    const IDENTIFIER_PATTERN = '/^[A-Za-z_][A-Za-z0-9_$]{0,254}\z/';

    /**
     * @param mixed $value
     * @return bool
     */
    public static function isIdentifier($value)
    {
        return is_string($value) && 1 === preg_match(static::IDENTIFIER_PATTERN, $value);
    }

    /**
     * The request overrides a service allows, from its request_overrides setting.
     *
     * @param array $config Service config
     * @return string[]
     */
    public static function allowed(array $config)
    {
        $allowed = [];
        foreach (static::splitList($config['request_overrides'] ?? []) as $name) {
            $name = strtolower($name);
            if (in_array($name, static::IDENTIFIER_SETTINGS, true) || (static::CREDENTIALS === $name)) {
                $allowed[] = $name;
            }
        }

        return array_values(array_unique($allowed));
    }

    /**
     * The other schemas whose functions a service can call, from its function_schemas setting,
     * as DATABASE.SCHEMA or SCHEMA entries.
     *
     * @param array $config Service config
     * @return string[]
     */
    public static function functionSchemas(array $config)
    {
        return static::splitList($config['function_schemas'] ?? []);
    }

    /**
     * Apply the request values the service allows to its connection config.
     *
     * @param array   $config      Service config, updated in place
     * @param Request $request
     * @param string  $serviceName Service name, used in log entries
     * @throws BadRequestException
     */
    public static function apply(array &$config, Request $request, $serviceName = '')
    {
        $allowed = static::allowed($config);
        $applied = [];

        foreach (static::IDENTIFIER_SETTINGS as $name) {
            if (!in_array($name, $allowed, true)) {
                continue;
            }
            $value = $request->header($name);
            if (empty($value)) {
                $value = $request->query($name);
            }
            if (empty($value)) {
                continue;
            }
            if (!static::isIdentifier($value)) {
                throw new BadRequestException(
                    "The '$name' header or query parameter must be a Snowflake identifier: " .
                    'up to 255 letters, digits, underscores and dollar signs, starting with a letter or underscore.'
                );
            }
            $config[$name] = $value;
            $applied[] = $name;
        }

        if (in_array(static::CREDENTIALS, $allowed, true)) {
            $username = $request->header('username');
            $password = $request->header('password');
            if (!empty($username) || !empty($password)) {
                if (empty($username) || empty($password)) {
                    throw new BadRequestException(
                        'Send both the username and password headers to connect with request credentials.'
                    );
                }
                $config['username'] = $username;
                $config['password'] = $password;
                // The request credentials replace the configured sign-in, including key pair authentication.
                $config['key'] = null;
                $config['passcode'] = null;
                $config[static::CREDENTIALS_FROM_REQUEST] = true;
                $applied[] = 'username';
                $applied[] = 'password';
            }
        }

        static::logNotApplied($request, $serviceName, $allowed, $applied);
    }

    /**
     * Use the request's username and password as sent. The service replaces lookups in its settings when it is
     * created; this puts the request credentials back afterwards.
     *
     * @param array $config        Service config after lookups are replaced, updated in place
     * @param array $requestConfig Service config with the request overrides applied, before lookups are replaced
     */
    public static function keepRequestCredentials(array &$config, array $requestConfig)
    {
        if (true !== ($requestConfig[static::CREDENTIALS_FROM_REQUEST] ?? null)) {
            return;
        }

        $config['username'] = $requestConfig['username'] ?? null;
        $config['password'] = $requestConfig['password'] ?? null;
    }

    /**
     * Record connection settings sent with a request to this service that the service did not apply.
     *
     * @param Request  $request
     * @param string   $serviceName
     * @param string[] $allowed Request overrides the service allows
     * @param string[] $applied Settings taken from this request
     */
    protected static function logNotApplied(Request $request, $serviceName, array $allowed, array $applied)
    {
        $route = $request->route();
        if (empty($serviceName) || !is_object($route) || (0 !== strcasecmp((string)$route->parameter('service'), $serviceName))) {
            return;
        }

        $names = [];
        $credentialsInQuery = false;
        foreach (static::RECOGNIZED as $name) {
            if (in_array($name, $applied, true)) {
                continue;
            }
            $inHeader = !empty($request->header($name));
            // The schema query parameter is also a list option for tables, so only a schema header is reported.
            $inQuery = ('schema' !== $name) && !empty($request->query($name));
            if (!$inHeader && !$inQuery) {
                continue;
            }
            $names[] = $name;
            if (!$inHeader && in_array($name, ['username', 'password'], true)) {
                $credentialsInQuery = true;
            }
        }

        if (empty($names)) {
            return;
        }

        $options = [];
        foreach (static::IDENTIFIER_SETTINGS as $name) {
            if (in_array($name, $names, true)) {
                $options[] = ucfirst($name);
            }
        }
        if (!in_array(static::CREDENTIALS, $allowed, true) && array_intersect(['username', 'password'], $names)) {
            $options[] = 'Username and Password';
        }

        $message = "Snowflake service '$serviceName' uses its configured connection settings and did not apply " .
            'the request value(s) for ' . implode(', ', $names) . '.';
        if (!empty($options)) {
            $message .= ' To apply request values, select ' . implode(', ', $options) .
                " under Request Overrides in the service's settings.";
        }
        if ($credentialsInQuery) {
            $message .= ' Request credentials are read from the username and password headers only.';
        }
        if (array_intersect(['hostname', 'account', 'key', 'passcode'], $names)) {
            $message .= " Hostname, account, key and passcode always come from the service's settings.";
        }

        \Log::warning($message);
    }

    /**
     * @param mixed $list Array or comma-separated string
     * @return string[]
     */
    protected static function splitList($list)
    {
        if (is_string($list)) {
            $list = explode(',', $list);
        }
        if (!is_array($list)) {
            return [];
        }

        $out = [];
        foreach ($list as $item) {
            if (is_string($item) && ('' !== ($item = trim($item)))) {
                $out[] = $item;
            }
        }

        return $out;
    }
}
