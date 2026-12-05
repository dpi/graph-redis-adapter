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
 * When the script runs out of budget, $fallback searches in PHP instead.
 */
final readonly class LuaFewestHops implements Algorithm\FewestHops\FewestHops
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
        private Algorithm\FewestHops\FewestHops $fallback,
    ) {
    }

    public function find(Algorithm\FewestHops\FewestHopsQuery $query): ?Traversal\Path
    {
        [$from, $to] = $this->ids->qualifiedList($query->from, $query->to);
        $found = ($this->lua)('fewest', $from, $to, $query->maxHops, $query->filter ?? new Filter\PathFilter());
        if (null === $found) {
            return $this->fallback->find($query);
        }
        if ([] === $found) {
            return null;
        }

        return Algorithm\Search\Route\RouteHydrator::paths([new Algorithm\Search\Route\Route(array_map(Support\Value::string(...), $found))], $this->routeData)[0];
    }
}
