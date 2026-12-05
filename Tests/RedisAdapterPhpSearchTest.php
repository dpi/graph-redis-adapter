<?php

/*
 * This file is part of dpi/graph-redis-adapter.
 *
 * SPDX-License-Identifier: BSD-3-Clause
 * License text: https://spdx.org/licenses/BSD-3-Clause.html
 */

declare(strict_types=1);

namespace Dpi\Graph\Adapter\Bridge\Redis\Tests;

use Dpi\Graph\Adapter\Bridge\Redis;
use Dpi\Graph\Algorithm;
use Dpi\Graph\Id;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;

/**
 * The whole contract with the searches in PHP, over the neighbourhood read hop
 * by hop.
 */
#[RequiresPhpExtension('redis')]
#[Group('valkey')]
final class RedisAdapterPhpSearchTest extends RedisAdapterTest
{
    #[\Override]
    protected function search(): Redis\Search
    {
        return Redis\Search::Php;
    }

    /**
     * The search reports what the search read.
     */
    #[\Override]
    public function testSearchStats(): void
    {
        $this->store->algorithm(Algorithm\FewestHops\FewestHops::class)->find(new Algorithm\FewestHops\FewestHopsQuery(
            from: Id\NodeId::of('ROM'),
            to: Id\NodeId::of('LON'),
        ));

        // read just Rome
        self::assertSame(1, $this->store->lastLoad()->nodes ?? null);
        self::assertSame(0, $this->store->lastLoad()?->edges);
    }
}
