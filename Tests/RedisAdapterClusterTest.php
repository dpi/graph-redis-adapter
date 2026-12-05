<?php

/*
 * This file is part of dpi/graph-redis-adapter.
 *
 * SPDX-License-Identifier: BSD-3-Clause
 * License text: https://spdx.org/licenses/BSD-3-Clause.html
 */

declare(strict_types=1);

namespace Dpi\Graph\Adapter\Bridge\Redis\Tests;

use Dpi\Graph\Adapter;
use Dpi\Graph\Adapter\Bridge\Redis;
use Dpi\Graph\AdapterGraphStore;
use Dpi\Graph\Algorithm;
use Dpi\Graph\Id;
use Dpi\Graph\Tests;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;

/**
 * Runs the whole contract on a Valkey cluster (the compose valkey-cluster, at
 * VALKEY_CLUSTER_TEST_SEED) through \RedisCluster.
 *
 * Every multi-key command must keep to one slot, or the cluster refuses the
 * command with CROSSSLOT. Skipped when the seed is not set, because only the
 * compose php container can reach the cluster.
 */
#[RequiresPhpExtension('redis')]
#[Group('valkey')]
final class RedisAdapterClusterTest extends Tests\Contract\AbstractGraphAdapterContract
{
    private Redis\Search $search = Redis\Search::Lua;

    #[\Override]
    protected function createAdapter(): Adapter\GraphAdapterInterface
    {
        $seed = Tests\Env::get('VALKEY_CLUSTER_TEST_SEED');
        if (null === $seed) {
            self::markTestSkipped('VALKEY_CLUSTER_TEST_SEED is not set: run it in the compose php container');
        }

        return new Redis\RedisAdapter(new \RedisCluster(null, [$seed], 5.0, 5.0), 'contract_test', $this->search);
    }

    /**
     * @return iterable<string, array{Redis\Search}>
     */
    public static function searches(): iterable
    {
        yield 'lua' => [Redis\Search::Lua];
        yield 'php' => [Redis\Search::Php];
    }

    /**
     * Searches keep to one slot.
     */
    #[DataProvider('searches')]
    public function testSearchSlot(Redis\Search $search): void
    {
        $this->search = $search;
        $store = new AdapterGraphStore($this->isolate($this->createAdapter()));

        self::assertSame(4, $store->algorithm(Algorithm\FewestHops\FewestHops::class)->find(new Algorithm\FewestHops\FewestHopsQuery(
            from: Id\NodeId::of('LON'),
            to: Id\NodeId::of('VIE'),
        ))?->hops());
        self::assertNotEmpty($store->algorithm(Algorithm\CheapestPaths\CheapestPaths::class)->find(new Algorithm\CheapestPaths\CheapestPathsQuery(
            from: Id\NodeId::of('LON'),
            to: Id\NodeId::of('VIE'),
            weightProp: 'distanceKm',
            costCap: new Algorithm\CheapestPaths\CostCap(prop: 'minutes', max: 1250),
        )));
        self::assertNotEmpty($store->algorithm(Algorithm\Reachable\Reachable::class)->find(new Algorithm\Reachable\ReachableQuery(
            from: Id\NodeId::of('LON'),
            maxHops: 2,
        )));
    }
}
