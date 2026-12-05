<?php

/*
 * This file is part of dpi/graph-redis-adapter.
 *
 * SPDX-License-Identifier: BSD-3-Clause
 * License text: https://spdx.org/licenses/BSD-3-Clause.html
 */

declare(strict_types=1);

namespace Dpi\Graph\Adapter\Bridge\Redis\Tests;

use Dpi\Graph\Algorithm;
use Dpi\Graph\Id;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;

/**
 * Runs the whole contract with a Lua budget so small that searches give up in
 * the server and finish in PHP, with the same answers.
 */
#[RequiresPhpExtension('redis')]
#[Group('valkey')]
final class RedisAdapterBudgetTest extends RedisAdapterTest
{
    #[\Override]
    protected function budget(): int
    {
        return 2;
    }

    /**
     * The search reports what the search read.
     */
    #[\Override]
    public function testSearchStats(): void
    {
        $this->store->algorithm(Algorithm\FewestHops\FewestHops::class)->find(new Algorithm\FewestHops\FewestHopsQuery(
            from: Id\NodeId::of('LON'),
            to: Id\NodeId::of('VIE'),
        ));

        self::assertSame(4, $this->store->algorithm(Algorithm\FewestHops\FewestHops::class)->find(new Algorithm\FewestHops\FewestHopsQuery(
            from: Id\NodeId::of('LON'),
            to: Id\NodeId::of('VIE'),
        ))?->hops());
        // the report of the PHP search, not of the script
        self::assertGreaterThan(2, $this->store->lastLoad()->nodes ?? 0);
    }
}
