<?php

/*
 * This file is part of dpi/graph-redis-adapter.
 *
 * SPDX-License-Identifier: BSD-3-Clause
 * License text: https://spdx.org/licenses/BSD-3-Clause.html
 */

declare(strict_types=1);

namespace Dpi\Graph\Adapter\Bridge\Redis;

use Dpi\Graph\Adapter;

/**
 * Builds a RedisAdapter, on Valkey or Redis, from a DSN such as
 * valkey://user:password@host:6379/graph-name.
 *
 * When the DSN has no path, the graph is named "graph". valkeys:// connects
 * over TLS, which ElastiCache Serverless requires. Options:
 *
 *   ?cluster=1        connect as a cluster client (\RedisCluster), with the host as the seed; for ElastiCache with
 *                     cluster mode enabled, and for Serverless
 *   ?search=php       search in PHP rather than in a Lua script (see Search)
 *   ?budget=50000     the most work a Lua search may do before the search runs in PHP instead
 */
#[Adapter\Factory\AsGraphAdapter('Valkey/Redis', ['valkey', 'valkeys'], 'valkey://:password@host:6379/graph-name', extensions: ['redis'])]
final class RedisAdapterFactory implements Adapter\Factory\GraphAdapterFactoryInterface
{
    private const TIMEOUT = 5.0;

    public function create(Adapter\Factory\Dsn $dsn): RedisAdapter
    {
        if ('' === $dsn->getHost()) {
            throw new \InvalidArgumentException('A Valkey/Redis DSN looks like valkey://:password@host:6379/graph-name');
        }
        $tls = 'valkeys' === $dsn->getScheme();
        $port = (int) $dsn->getPort(6379);
        $user = $dsn->getUser();
        $password = $dsn->getPassword();
        $auth = null === $password || '' === $password ? null : (null === $user || '' === $user ? $password : [$user, $password]);

        // A failed connection throws, and phpredis also raises a warning, which
        // @ hides.
        if (filter_var($dsn->getOption('cluster', false), \FILTER_VALIDATE_BOOL)) {
            $redis = @new \RedisCluster(null, [($tls ? 'tls://' : '') . "{$dsn->getHost()}:{$port}"], self::TIMEOUT, self::TIMEOUT, true, $auth, $tls ? ['verify_peer' => true] : null);
        } else {
            $redis = new \Redis();
            // reuses the socket across requests under FPM
            @$redis->pconnect(($tls ? 'tls://' : '') . $dsn->getHost(), $port, self::TIMEOUT);
            $redis->setOption(\Redis::OPT_READ_TIMEOUT, self::TIMEOUT);
            if (null !== $auth) {
                $redis->auth($auth);
            }
        }

        $search = $dsn->getOption('search', Search::Lua->value);
        $budget = $dsn->getOption('budget');

        return new RedisAdapter(
            $redis,
            '' === ($graph = ltrim($dsn->getPath() ?? '', '/')) ? 'graph' : $graph,
            Search::tryFrom(is_string($search) ? $search : '') ?? throw new \InvalidArgumentException('?search= is lua or php'),
            is_numeric($budget) ? (int) $budget : 50_000,
        );
    }

    public function supports(Adapter\Factory\Dsn $dsn): bool
    {
        return in_array($dsn->getScheme(), ['valkey', 'valkeys'], true);
    }
}
