<?php

/*
 * This file is part of dpi/graph-redis-adapter.
 *
 * SPDX-License-Identifier: BSD-3-Clause
 * License text: https://spdx.org/licenses/BSD-3-Clause.html
 */

declare(strict_types=1);

namespace Dpi\Graph\Adapter\Bridge\Redis\Algorithm;

use Dpi\Graph\Adapter;
use Dpi\Graph\Algorithm;
use Dpi\Graph\Filter;
use Dpi\Graph\Support;
use Dpi\Graph\Traversal;

/**
 * Searches in the server, in the Lua script (lua/search.lua).
 *
 * The script handles only searches that follow edges forwards, without
 * terminals; $fallback searches in PHP for any other search, and when the
 * script runs out of budget.
 */
final readonly class LuaReachable implements Algorithm\Reachable\Reachable
{
    /**
     * @param \Closure(string, string, string, int, Filter\PathFilter): (list<mixed>|null) $lua
     *   RedisAdapter::lua()
     * @param \Closure(list<string>, list<array{0: string, 1: string}>): Algorithm\Search\Route\RouteData $routeData
     */
    public function __construct(
        private \Closure $lua,
        private \Closure $routeData,
        private Adapter\Storage\StorageIds $ids,
        private Algorithm\Reachable\Reachable $fallback,
    ) {
    }

    public function find(Algorithm\Reachable\ReachableQuery $query): Traversal\ReachableResult
    {
        if (Traversal\Direction::Out !== $query->direction || !$query->terminals->isEmpty()) {
            return $this->fallback->find($query);
        }
        $found = ($this->lua)('reachable', $this->ids->qualified($query->from), '', $query->maxHops, $query->filter ?? new Filter\PathFilter());
        if (null === $found) {
            return $this->fallback->find($query);
        }

        // The script returns [id, hops, via] triples, in no set order.
        $rows = [];
        for ($i = 0, $n = count($found); $i + 2 < $n; $i += 3) {
            $rows[] = ['id' => Support\Value::string($found[$i]), 'hops' => Support\Value::int($found[$i + 1]), 'via' => Support\Value::string($found[$i + 2])];
        }
        usort($rows, static fn (array $a, array $b): int => 0 !== ($byHops = $a['hops'] <=> $b['hops']) ? $byHops : strcmp($a['id'], $b['id']));

        return Algorithm\Search\Route\RouteHydrator::reached($rows, $this->routeData, $this->ids);
    }
}
