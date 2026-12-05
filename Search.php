<?php

/*
 * This file is part of dpi/graph-redis-adapter.
 *
 * SPDX-License-Identifier: BSD-3-Clause
 * License text: https://spdx.org/licenses/BSD-3-Clause.html
 */

declare(strict_types=1);

namespace Dpi\Graph\Adapter\Bridge\Redis;

/**
 * Where RedisAdapter runs a path search.
 */
enum Search: string
{
    /**
     * Searches in the server, in a Lua script: one round trip per search.
     *
     * A search that would do more work than the budget allows gives up in the
     * server and runs in PHP instead. So a search never blocks the
     * single-threaded server for long.
     */
    case Lua = 'lua';

    /**
     * Searches in PHP, over the neighbourhood read one hop at a time (like the
     * SqlAdapter frontier loading).
     *
     * A search costs a round trip or two per hop, and nothing heavy ever runs
     * in the server.
     */
    case Php = 'php';
}
