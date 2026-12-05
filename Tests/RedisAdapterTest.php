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
use Dpi\Graph\Node;
use Dpi\Graph\Tests;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;

/**
 * Runs the contract against the Valkey at VALKEY_TEST_HOST:VALKEY_TEST_PORT,
 * searching in Lua, in a namespace of the graph "contract_test".
 *
 * Skipped without phpredis.
 */
#[RequiresPhpExtension('redis')]
#[Group('valkey')]
class RedisAdapterTest extends Tests\Contract\AbstractGraphAdapterContract
{
    #[\Override]
    final protected function createAdapter(): Adapter\GraphAdapterInterface
    {
        return new Redis\RedisAdapter(self::connect(), 'contract_test', $this->search(), $this->budget());
    }

    protected function search(): Redis\Search
    {
        return Redis\Search::Lua;
    }

    protected function budget(): int
    {
        return 50_000;
    }

    final public static function connect(): \Redis
    {
        $redis = new \Redis();
        $redis->connect(Tests\Env::require('VALKEY_TEST_HOST'), (int) (Tests\Env::get('VALKEY_TEST_PORT') ?? 6379));

        return $redis;
    }

    /**
     * The fields of an edge are <to>| and <to>|<prop>, split at the last |, so
     * an id that contains | must not be read as an edge of another node.
     */
    final public function testFieldSeparatorIds(): void
    {
        $this->store->import(Node\Nodes::fromArray(['a' => [], 'a|b' => [], 'a|b|' => []]), Tests\Fixture\Edges::of([['a', 'a', ['w' => 1]], ['a', 'a|b', ['w' => 2]], ['a', 'a|b|', ['w' => 3]]]));

        self::assertEqualsCanonicalizing([['a', 'a', ['w' => 1]], ['a', 'a|b', ['w' => 2]], ['a', 'a|b|', ['w' => 3]]], $this->edgesFrom('a'));
        self::assertSame(Id\NodeId::list(['a', 'a|b']), $this->store->algorithm(Algorithm\FewestHops\FewestHops::class)->find(new Algorithm\FewestHops\FewestHopsQuery(
            from: Id\NodeId::of('a'),
            to: Id\NodeId::of('a|b'),
        ))?->ids());
        self::assertSame(2.0, $this->store->algorithm(Algorithm\CheapestPaths\CheapestPaths::class)->find(new Algorithm\CheapestPaths\CheapestPathsQuery(
            from: Id\NodeId::of('a'),
            to: Id\NodeId::of('a|b'),
            weightProp: 'w',
        ))[0]->weight ?? null);

        self::assertTrue($this->store->disconnect(Id\NodeId::of('a'), Id\NodeId::of('a|b')));
        self::assertEqualsCanonicalizing([['a', 'a', ['w' => 1]], ['a', 'a|b|', ['w' => 3]]], $this->edgesFrom('a'));

        self::assertTrue($this->store->deleteNode(Id\NodeId::of('a|b|')));
        self::assertSame([['a', 'a', ['w' => 1]]], $this->edgesFrom('a'));
    }

    /**
     * @return list<array{0: string, 1: string, 2?: array<string,mixed>}>
     */
    private function edgesFrom(string $from): array
    {
        return array_filter(Tests\Fixture\Edges::values($this->store->edges()), static fn (array $edge): bool => $from === $edge[0])
            |> array_values(...);
    }

    /**
     * Every key of a graph shares the graph hash tag.
     */
    final public function testHashTag(): void
    {
        $keys = self::connect()->keys('*' . static::$namespace . '*');

        self::assertNotEmpty($keys);
        foreach ($keys as $key) {
            self::assertStringStartsWith('{contract_test__' . static::$namespace . '}:', $key);
        }
    }

    /**
     * A graph from the layout before nodes had keys (a set of node ids) is
     * unlinked.
     */
    final public function testSchemaUpgrade(): void
    {
        $prefix = '{contract_test__' . static::$namespace . '}';
        $redis = self::connect();
        $redis->sAdd("{$prefix}:nodes", 'OLD');
        $redis->hSet("{$prefix}:n:OLD", 'name', '"Old"');
        $redis->hSet("{$prefix}:o:OLD", 'LON|', '');

        $this->store->ensureSchema();

        self::assertSame(0, $redis->exists("{$prefix}:nodes", "{$prefix}:n:OLD", "{$prefix}:o:OLD"));
        self::assertSame('London', $this->store->loadNode(Id\NodeId::of('LON'))?->props['name']);
    }

    /**
     * A reset leaves no keys behind.
     */
    final public function testResetKeys(): void
    {
        $this->store->reset();

        self::assertSame([], self::connect()->keys('{contract_test__' . static::$namespace . '}:*'));
    }

    /**
     * The search reports what the search read.
     */
    public function testSearchStats(): void
    {
        // Rome has no outgoing edges
        $this->store->algorithm(Algorithm\FewestHops\FewestHops::class)->find(new Algorithm\FewestHops\FewestHopsQuery(
            from: Id\NodeId::of('ROM'),
            to: Id\NodeId::of('LON'),
        ));

        self::assertSame(1, $this->store->lastLoad()->nodes ?? null);
        self::assertSame(0, $this->store->lastLoad()?->edges);
    }

    /**
     * The factory builds the adapter from a DSN.
     */
    final public function testFactoryDsn(): void
    {
        $factory = new Redis\RedisAdapterFactory();
        $dsn = sprintf('valkey://%s:%d/contract_test?search=php&budget=10', Tests\Env::require('VALKEY_TEST_HOST'), (int) (Tests\Env::get('VALKEY_TEST_PORT') ?? 6379));

        self::assertTrue($factory->supports(new Adapter\Factory\Dsn($dsn)));
        self::assertTrue($factory->supports(new Adapter\Factory\Dsn('valkeys://host/graph')));

        $store = new AdapterGraphStore($factory->create(new Adapter\Factory\Dsn($dsn))->withNamespace(static::$namespace));
        self::assertSame(4, $store->algorithm(Algorithm\FewestHops\FewestHops::class)->find(new Algorithm\FewestHops\FewestHopsQuery(
            from: Id\NodeId::of('LON'),
            to: Id\NodeId::of('VIE'),
        ))?->hops());
    }

    /**
     * A graph name is not a hash tag.
     */
    final public function testGraphNameHashTag(): void
    {
        $this->expectException(\InvalidArgumentException::class);
        new Redis\RedisAdapter(self::connect(), 'a}b');
    }
}
