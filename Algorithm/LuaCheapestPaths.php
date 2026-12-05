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

/**
 * Searches in the server, in the Lua script (lua/search.lua).
 *
 * When the script runs out of budget, $fallback searches in PHP instead.
 */
final readonly class LuaCheapestPaths implements Algorithm\CheapestPaths\CheapestPaths
{
    /**
     * @param \Closure(string, string, string, int, Filter\PathFilter, string, ?string, int|float|null, int): (list<mixed>|null) $lua
     *   RedisAdapter::lua()
     * @param \Closure(list<string>, list<array{0: string, 1: string}>): Algorithm\Search\Route\RouteData $routeData
     */
    public function __construct(
        private \Closure $lua,
        private \Closure $routeData,
        private Adapter\Storage\StorageIds $ids,
        private Algorithm\CheapestPaths\CheapestPaths $fallback,
    ) {
    }

    public function find(Algorithm\CheapestPaths\CheapestPathsQuery $query): array
    {
        [$from, $to] = $this->ids->qualifiedList($query->from, $query->to);
        $found = ($this->lua)('cheapest', $from, $to, $query->maxHops, $query->filter ?? new Filter\PathFilter(), $query->weightProp, $query->costCap?->prop, $query->costCap?->max, $query->limit);
        if (null === $found) {
            return $this->fallback->find($query);
        }

        /** @var list<list<string>> $found each row is [weight, cost or '', node ids...] */
        $routes = array_map(static fn (array $row): Algorithm\Search\Route\Route => new Algorithm\Search\Route\Route(
            array_map(strval(...), array_slice($row, 2)),
            (float) $row[0],
            '' === $row[1] ? null : (float) $row[1],
        ), $found);

        return Algorithm\Search\Route\RouteHydrator::paths($routes, $this->routeData);
    }
}
