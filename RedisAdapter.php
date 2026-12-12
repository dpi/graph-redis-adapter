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
use Dpi\Graph\Adapter\Bridge\Redis;
use Dpi\Graph\Algorithm;
use Dpi\Graph\Filter;
use Dpi\Graph\Filter\Terminals;
use Dpi\Graph\Id;
use Dpi\Graph\Node;
use Dpi\Graph\Profile;
use Dpi\Graph\Props;
use Dpi\Graph\Support;
use Dpi\Graph\Traversal;
use Dpi\Graph\Traversal\Path;

use function Safe\file_get_contents;

use Symfony\Component\Stopwatch\Stopwatch;

/**
 * A GraphAdapterInterface on plain Redis or Valkey, with no modules, so the
 * adapter runs on managed services such as ElastiCache Serverless and
 * Memorystore.
 *
 * Needs phpredis.
 *
 * A whole graph lives in one slot. Multi-key writes are Lua scripts, and path
 * searches run in a Lua script (Search::Lua) or in PHP (Search::Php).
 *
 * @phpstan-import-type EdgeRow from Adapter\Query\EdgeQuery
 */
final class RedisAdapter implements Adapter\GraphAdapterInterface, Adapter\Profile\LoadReporterInterface, Adapter\Storage\NodeFactoryAwareInterface, Adapter\Storage\PropsFactoryAwareInterface, Algorithm\Search\Source\SearchSourceInterface
{
    use Adapter\Storage\IdPropertyTrait;
    use Adapter\Storage\NodeFactoryAwareTrait;
    use Adapter\Storage\PropsFactoryAwareTrait;
    use Algorithm\AlgorithmProviderTrait;

    private const CHUNK = 500;
    private const GRAPH_NAME = '/^[A-Za-z0-9_.-]{1,64}$/';

    /**
     * The pattern for a namespace: the characters a graph name may contain,
     * because the namespace forms the end of the graph name in the hash tag,
     * {<graph name>__<namespace>}.
     */
    private const NAMESPACE_PATTERN = '/^[A-Za-z0-9_.-]{1,64}$/';
    private const NAMESPACE_RULE = 'up to 64 letters, digits, "_", "." or "-"';

    /**
     * @var array<string, array{0: string, 1: string}>
     *   script name => [source, SHA-1]
     */
    private static array $scripts = [];

    private ?Profile\GraphLoad $lastLoad = null;

    /**
     * The hash tag that every key of this graph starts with.
     */
    private readonly string $prefix;

    /**
     * @param string $graphName
     *   letters, digits, `_`, `.` and `-`; the graph keys are {<graph
     *   name>}:...
     * @param int $budget
     *   the most work (edges examined, partial paths made) a Lua search may do
     *   before giving up, so that the search runs in PHP instead. A unit is
     *   about 2 µs of server time (measured), so 50k blocks the server for
     *   about 100 ms at most. The hardest benchmark query at 100k nodes
     *   (cheapest k=3 within 8 hops) does about 15k units.
     */
    public function __construct(
        private readonly \Redis|\RedisCluster $redis,
        private readonly string $graphName = 'graph',
        private readonly Search $search = Search::Lua,
        private readonly int $budget = 50_000,
        private readonly ?string $namespace = null,
    ) {
        if (1 !== preg_match(self::GRAPH_NAME, $graphName)) {
            throw new \InvalidArgumentException(sprintf('A Redis graph name is up to 64 letters, digits, "_", "." or "-", got "%s"', $graphName));
        }
        $this->prefix = '{' . $graphName . (null === Adapter\Storage\GraphNamespace::check($namespace, self::NAMESPACE_PATTERN, self::NAMESPACE_RULE) ? '' : "__{$namespace}") . '}';
    }

    /**
     * There is nothing to create: keys appear as the keys are written.
     *
     * A graph in the layout from before nodes had keys (a P:nodes set of node
     * ids) is unlinked. Such a graph cannot be read, and is loaded again from
     * the graph sources.
     */
    public function ensureSchema(): void
    {
        if ($this->redis->exists($this->key('nodes')) > 0) {
            $keys = [$this->key('nodes'), $this->key('paths')];
            foreach ($this->members('nodes') as $id) {
                array_push($keys, $this->key('n', $id), $this->key('o', $id), $this->key('i', $id), $this->key('u', $id));
            }
            $this->unlinkPaths($keys);
        }
    }

    /**
     * Unlinks every key of the graph.
     *
     * The keys are found from the node keys and the path set, not by SCAN. On a
     * cluster, SCAN sees only one node, and like KEYS, SCAN is not available
     * everywhere.
     */
    public function reset(): void
    {
        $keys = [$this->key('keys'), $this->key('ids'), $this->key('seq'), $this->key('paths')];
        foreach ($this->nodeKeys() as $key) {
            array_push($keys, $this->key('n', $key), $this->key('o', $key), $this->key('i', $key), $this->key('u', $key));
        }
        $this->unlinkPaths($keys);
    }

    /**
     * Unlinks $keys, plus the keys of the saved paths.
     *
     * @param list<string> $keys
     */
    private function unlinkPaths(array $keys): void
    {
        foreach ($this->members('paths') as $id) {
            array_push($keys, $this->key('p', $id), $this->key('s', $id));
        }

        foreach (array_chunk($keys, self::CHUNK) as $chunk) {
            $this->redis->unlink($chunk);
        }
    }

    /**
     * A namespace is a separate graph.
     *
     * The namespace keys are {<graph name>__<namespace>}:..., in a separate
     * slot for the namespace.
     */
    #[\NoDiscard]
    public function withNamespace(?string $namespace): static
    {
        return new self(
            redis: $this->redis,
            graphName: $this->graphName,
            search: $this->search,
            budget: $this->budget,
            namespace: $namespace,
        )
            |> $this->keepPropsFactory(...)
            |> $this->keepNodeFactory(...)
            |> $this->keepIdProperty(...);
    }

    public function acceptsNamespace(string $namespace): bool
    {
        return 1 === preg_match(self::NAMESPACE_PATTERN, $namespace);
    }

    /**
     * Lists the namespaces that have a node, by using SCAN to find the {<graph
     * name>__<namespace>}:keys hash of each namespace (on a cluster, SCAN runs
     * on each primary).
     *
     * A saved path needs nodes, and Redis deletes an empty hash, so this finds
     * every namespace with data. There is no schema, so a namespace without
     * data does not count as a namespace.
     */
    public function namespaces(): array
    {
        $pattern = '{' . $this->graphName . '__*}:keys';
        $keys = [];
        foreach ($this->redis instanceof \RedisCluster ? $this->redis->_masters() : [null] as $primary) {
            $iterator = null;
            do {
                $found = null === $primary || $this->redis instanceof \Redis
                    ? $this->redis->scan($iterator, $pattern, 1000)
                    : $this->redis->scan($iterator, $primary, $pattern, 1000);
                array_push($keys, ...array_map(strval(...), is_array($found) ? $found : []));
            } while ($iterator > 0);
        }

        return Adapter\Storage\GraphNamespace::extract($keys, '/^\{' . preg_quote($this->graphName, '/') . '__(.+)\}:keys$/', self::NAMESPACE_PATTERN);
    }

    /**
     * Counts nodes by the size of the node-key hash.
     *
     * Counts edges by adding up the inbound sets: each node has a set of the
     * nodes with an edge into that node, and each member of a set is one edge.
     */
    public function counts(): Adapter\GraphCounts
    {
        return Adapter\GraphCounts::lazy(
            fn (): int => max(0, Support\Value::int($this->redis->hLen($this->key('keys')))),
            function (): int {
                $edges = 0;
                foreach (array_chunk($this->nodeKeys(), self::CHUNK) as $chunk) {
                    $replies = $this->batch(function (\Redis|\RedisCluster $redis) use ($chunk): void {
                        foreach ($chunk as $id) {
                            $redis->sCard($this->key('i', $id));
                        }
                    });
                    $edges += array_sum(array_map(Support\Value::int(...), $replies));
                }

                return max(0, $edges);
            },
        );
    }

    public function drop(): void
    {
        $this->reset();
    }

    public function upsertNode(Id\NodeId $nodeId, Props\NodePropsInterface $props): void
    {
        $this->script('upsert_node', [$this->key('keys'), $this->key('ids'), $this->key('seq')], [$this->prefix, $this->storageIds()->qualified($nodeId), ...self::flat(self::encode($props->toArray()))]);
    }

    public function loadNode(Id\NodeId $nodeId): ?Node\NodeWithProps
    {
        $id = $this->storageIds()->qualified($nodeId);
        foreach ($this->nodeHashes([$id]) as $props) {
            return $this->nodeOf($id, $props);
        }

        return null;
    }

    /**
     * Reads one chunk of nodes at a time: from the hash of node keys (read
     * whole, because HSCAN may repeat fields), or from the ids that the
     * criteria give, each id looked up in that hash.
     *
     * Property tests run in PHP (NodeQuery::select()), edge tests run through
     * edges(), and reading stops at the limit.
     */
    public function nodes(?Filter\Criteria\NodeCriteriaInterface $criteria = null): iterable
    {
        $query = Adapter\Query\NodeQuery::of($criteria, $this->storageIds());
        foreach ($query->select($this->nodeHashes($query->sort($query->ids ?? array_keys($this->nodeKeys()))), edges: $this->edges(...)) as $id => $props) {
            $node = $this->nodeOf($id, $props, $query->class);

            yield $node->node => $node->props;
        }
    }

    /**
     * Yields the properties of each id in $ids that is a node, one chunk at a
     * time.
     *
     * @param list<string> $ids
     *   qualified ids
     *
     * @return \Generator<string, array<string,mixed>>
     *   qualified id => properties
     */
    private function nodeHashes(array $ids): \Generator
    {
        foreach (array_chunk($ids, self::CHUNK) as $chunk) {
            $keys = $this->keysOf($chunk);
            $replies = $this->batch(function (\Redis|\RedisCluster $redis) use ($keys): void {
                foreach ($keys as $key) {
                    $redis->hGetAll($this->key('n', $key));
                }
            });
            foreach (array_keys($keys) as $i => $id) {
                yield $id => self::decode($replies[$i]);
            }
        }
    }

    public function deleteNode(Id\NodeId $nodeId): bool
    {
        return 1 === $this->script('delete_node', [$this->key('keys'), $this->key('ids')], [$this->prefix, $this->storageIds()->qualified($nodeId), (string) $nodeId]);
    }

    public function connect(Id\NodeId $fromId, Id\NodeId $toId, Props\EdgePropsInterface $props): void
    {
        [$from, $to] = $this->storageIds()->qualifiedList($fromId, $toId);
        $this->script('connect', [$this->key('keys')], [$this->prefix, $from, $to, "Unknown node: {$fromId} or {$toId}", ...self::flat(self::encode($props->toArray()))]);
    }

    /**
     * Reads the edge hashes of start nodes, one chunk at a time, and in order
     * when the criteria ask for a page.
     *
     * The start nodes are, in order of preference: the start nodes of the ids,
     * the given start nodes, the nodes in the end nodes' inbound sets, or every
     * node. Everything else is tested in PHP (EdgeQuery::select()), and reading
     * stops at the limit.
     */
    public function edges(?Filter\Criteria\EdgeCriteriaInterface $criteria = null): iterable
    {
        $query = Adapter\Query\EdgeQuery::of($criteria, $this->storageIds(), $this->propsFactory());
        if ($query->none()) {
            return;
        }
        $sources = match (true) {
            null !== $query->ids => $this->keysOf(array_column($query->ids, 0) |> array_unique(...) |> array_values(...)),
            null !== $query->from => $this->keysOf($query->from),
            null !== $query->to => $this->sourcesOf($this->keysOf($query->to)),
            default => $this->nodeKeys(),
        };
        if ($query->ordered()) {
            uksort($sources, strcmp(...));
        }

        yield from $query->select($this->edgeHashes($sources, $query->ordered()));
    }

    /**
     * Returns the nodes with an edge into any node in $keys, read from those
     * nodes' inbound sets.
     *
     * @param array<string, string> $keys
     *   qualified id => key
     *
     * @return array<string, string>
     *   qualified id => key
     */
    private function sourcesOf(array $keys): array
    {
        $sources = [];
        foreach (array_chunk($keys, self::CHUNK) as $chunk) {
            $sets = $this->batch(function (\Redis|\RedisCluster $redis) use ($chunk): void {
                foreach ($chunk as $key) {
                    $redis->sMembers($this->key('i', $key));
                }
            });
            foreach ($sets as $set) {
                foreach (is_array($set) ? $set : [] as $source) {
                    $sources[Support\Value::string($source)] = true;
                }
            }
        }

        $keys = [];
        foreach ($this->idsOf(array_map(strval(...), array_keys($sources))) as $key => $id) {
            $keys[$id] = (string) $key;
        }

        return $keys;
    }

    /**
     * Yields the edges out of each node in $sources, one chunk at a time.
     *
     * With $ordered, the edges of each node come in order of end node.
     *
     * @param array<array-key, string> $sources
     *   qualified id => key
     *
     * @return \Generator<int, EdgeRow>
     *   [from, to, properties]
     */
    private function edgeHashes(array $sources, bool $ordered): \Generator
    {
        foreach (array_chunk($sources, self::CHUNK, true) as $chunk) {
            $hashes = $this->batch(function (\Redis|\RedisCluster $redis) use ($chunk): void {
                foreach ($chunk as $key) {
                    $redis->hGetAll($this->key('o', $key));
                }
            });
            $edges = array_map(self::edgeMap(...), $hashes);
            $endKeys = array_merge(...array_map(array_keys(...), [[], ...$edges]))
                |> (static fn (array $keys): array => array_map(strval(...), $keys))
                |> array_unique(...)
                |> array_values(...);
            $ends = $this->idsOf($endKeys);
            foreach (array_keys($chunk) as $i => $from) {
                $out = [];
                foreach ($edges[$i] as $to => $props) {
                    $out[$ends[(int) $to]] = $props;
                }
                if ($ordered) {
                    uksort($out, strcmp(...));
                }
                foreach ($out as $to => $props) {
                    yield [$from, $to, $props];
                }
            }
        }
    }

    public function disconnect(Id\NodeId $fromId, Id\NodeId $toId): bool
    {
        return 1 === $this->script('disconnect', [$this->key('keys')], [$this->prefix, ...$this->storageIds()->qualifiedList($fromId, $toId)]);
    }

    public function savePath(Id\PathId $pathId, array $nodeIds, Props\Props $props): void
    {
        [$id, $nodeIds] = [$pathId->value, $this->storageIds()->qualifiedList(...$nodeIds)];
        $this->script(
            'save_path',
            [$this->key('keys'), $this->key('paths'), $this->key('p', $id), $this->key('s', $id)],
            [$this->prefix, $id, count($nodeIds), ...$nodeIds, ...self::flat(self::encode($props->toArray()))],
        );
    }

    public function loadPath(Id\PathId $pathId): ?Traversal\SavedPath
    {
        $id = $pathId->value;
        [$exists, $props, $keys] = $this->batch(function (\Redis|\RedisCluster $redis) use ($id): void {
            $redis->sIsMember($this->key('paths'), $id);
            $redis->hGetAll($this->key('p', $id));
            $redis->lRange($this->key('s', $id), 0, -1);
        });
        if (true !== $exists) {
            return null;
        }
        $keys = array_map(Support\Value::string(...), is_array($keys) ? array_values($keys) : []);
        $sources = array_slice($keys, 0, -1) |> array_unique(...) |> array_values(...);

        $replies = $this->batch(function (\Redis|\RedisCluster $redis) use ($keys, $sources): void {
            foreach ($keys as $key) {
                $redis->hGetAll($this->key('n', $key));
            }
            foreach ($sources as $source) {
                $redis->hGetAll($this->key('o', $source));
            }
        });
        $out = [];
        foreach ($sources as $i => $source) {
            $out[$source] = self::edgeMap($replies[count($keys) + $i]);
        }
        $ids = $this->idsOf($keys);

        $steps = [];
        for ($i = 0; $i < count($keys) - 1; $i++) {
            [$x, $y] = [$keys[$i], $keys[$i + 1]];
            $steps[] = $this->edgeOf($ids[$x], $ids[$y], $out[$x][$y] ?? ['missing' => true]);
        }

        return new Traversal\SavedPath(
            $pathId,
            Props\Props::of(self::decode($props)),
            array_map(fn (string $key, mixed $hash): Node\NodeWithProps => $this->nodeOf($ids[$key], self::decode($hash)), $keys, array_slice($replies, 0, count($keys))),
            $steps,
        );
    }

    public function paths(): iterable
    {
        foreach (array_chunk($this->members('paths'), self::CHUNK) as $ids) {
            $replies = $this->batch(function (\Redis|\RedisCluster $redis) use ($ids): void {
                foreach ($ids as $id) {
                    $redis->lRange($this->key('s', $id), 0, -1);
                    $redis->hGetAll($this->key('p', $id));
                }
            });
            $steps = array_map(static fn (int $i): array => array_map(Support\Value::string(...), is_array($replies[2 * $i]) ? array_values($replies[2 * $i]) : []), array_keys($ids));
            $nodes = $this->idsOf(array_merge(...[[], ...$steps]) |> array_unique(...) |> array_values(...));
            foreach ($ids as $i => $id) {
                yield $this->storageIds()->path($id, array_map(static fn (string $key): string => $nodes[$key], $steps[$i]), self::decode($replies[2 * $i + 1]));
            }
        }
    }

    public function deletePath(Id\PathId $pathId): bool
    {
        $id = $pathId->value;

        return 1 === $this->script('delete_path', [$this->key('paths'), $this->key('p', $id), $this->key('s', $id)], [$this->prefix, $id]);
    }

    /**
     * Imports through pipelines, in chunks.
     *
     * The import is not atomic, which the interface allows. Edges are checked
     * one chunk at a time, so a chunk with an edge to an unknown node is
     * refused as a whole.
     */
    public function import(iterable $nodes, iterable $edges): void
    {
        [$nodes, $edges] = [$this->storageIds()->nodes($nodes), $this->storageIds()->edges($edges)];
        $chunk = [];
        foreach ($nodes as $id => $props) {
            $chunk[] = [$id, $props];
            if (self::CHUNK === count($chunk)) {
                $this->importNodes($chunk);
                $chunk = [];
            }
        }
        $this->importNodes($chunk);

        $chunk = [];
        foreach ($edges as $edge) {
            $chunk[] = $edge;
            if (self::CHUNK === count($chunk)) {
                $this->importEdges($chunk);
                $chunk = [];
            }
        }
        $this->importEdges($chunk);
    }

    /**
     * Imports the node keys first, in one script that makes keys for the new
     * nodes.
     *
     * Then imports the nodes' properties.
     *
     * @param list<array{0: string, 1: array<string,mixed>}> $chunk
     *   [qualified id, props]
     */
    private function importNodes(array $chunk): void
    {
        if ([] === $chunk) {
            return;
        }
        $keys = $this->script('node_keys', [$this->key('keys'), $this->key('ids'), $this->key('seq')], array_column($chunk, 0));
        $keys = array_map(Support\Value::string(...), is_array($keys) ? array_values($keys) : []);
        $this->batch(function (\Redis|\RedisCluster $redis) use ($chunk, $keys): void {
            foreach ($chunk as $i => [, $props]) {
                if ([] !== $props) {
                    $redis->hMSet($this->key('n', $keys[$i]), self::encode($props));
                }
            }
        });
    }

    /**
     * @param list<EdgeRow> $chunk
     *   [from, to, props]
     */
    private function importEdges(array $chunk): void
    {
        if ([] === $chunk) {
            return;
        }

        $ids = [...array_column($chunk, 0), ...array_column($chunk, 1)] |> array_unique(...) |> array_values(...);
        $keys = $this->keysOf($ids);
        if (count($keys) !== count($ids)) {
            throw new \InvalidArgumentException('Unknown node in edges');
        }

        $this->batch(function (\Redis|\RedisCluster $redis) use ($chunk, $keys): void {
            foreach ($chunk as [$from, $to, $props]) {
                [$from, $to] = [$keys[$from], $keys[$to]];
                $fields = ["{$to}|" => ''];
                foreach (self::encode($props) as $prop => $json) {
                    $fields["{$to}|{$prop}"] = $json;
                }
                $redis->hMSet($this->key('o', $from), $fields);
                $redis->sAdd($this->key('i', $to), $from);
            }
        });
    }

    /**
     * Reads one hop per round trip, like the SqlAdapter frontier loading: a
     * pipelined read of the edges of each frontier node, then of the properties
     * of the new nodes when the filter tests nodes.
     *
     * With Direction::In, each hop reads the inbound sets instead.
     */
    public function explore(string $from, int $maxHops, Algorithm\Search\SearchScope $scope): Algorithm\Search\Exploration\ExplorationInterface
    {
        $keys = $this->keysOf([$from]);

        return new Algorithm\Search\Exploration\FrontierExploration(
            $from,
            $maxHops,
            $scope,
            function (string $id, Algorithm\Search\SearchScope $scope) use (&$keys): ?array {
                if (!isset($keys[$id])) {
                    return null;
                }

                return [] === $scope->filter->nodes ? [] : $this->nodeFields([$id], $keys, $scope->nodeFields())[$id];
            },
            function (array $ids, Algorithm\Search\SearchScope $scope) use (&$keys): array {
                return $this->step($ids, $keys, $scope);
            },
            function (array $ids, Algorithm\Search\SearchScope $scope) use (&$keys): array {
                return $this->nodeFields($ids, $keys, $scope->nodeFields());
            },
            $this->routeData(...),
            function (Algorithm\Search\Graph\CompactGraph $graph, float $ms): void {
                $this->lastLoad = new Profile\GraphLoad($ms, $graph->nodeCount(), $graph->edgeCount());
            },
        );
    }

    /**
     * With Search::Lua, the searches run in the server (Algorithm\Lua*), and in
     * PHP when the script runs out of budget.
     */
    protected function algorithms(): Algorithm\Algorithms
    {
        $defaults = new Algorithm\DefaultAlgorithms($this, $this, $this->storageIds());
        if (Search::Lua !== $this->search) {
            return $defaults->all();
        }

        return $defaults->all()
            ->with(Algorithm\FewestHops\FewestHops::class, new Redis\Algorithm\LuaFewestHops($this->lua(...), $this->routeData(...), $this->storageIds(), $defaults->fewestHops()))
            ->with(Algorithm\CheapestPaths\CheapestPaths::class, new Redis\Algorithm\LuaCheapestPaths($this->lua(...), $this->routeData(...), $this->storageIds(), $defaults->cheapestPaths()))
            ->with(Algorithm\Reachable\Reachable::class, new Redis\Algorithm\LuaReachable($this->lua(...), $this->routeData(...), $this->storageIds(), $defaults->reachable()));
    }

    public function lastLoad(): ?Profile\GraphLoad
    {
        return $this->lastLoad;
    }

    /**
     * Runs a search in the server.
     *
     * Returns the script result (see lua/search.lua), or null when the script
     * ran out of budget, and the search must run in PHP.
     *
     * @return list<mixed>|null
     */
    private function lua(
        string $mode,
        string $from,
        string $to,
        int $maxHops,
        Filter\PathFilter $filter,
        ?string $weightProp = null,
        ?string $costProp = null,
        int|float|null $maxCost = null,
        int $limit = 0,
    ): ?array {
        $load = (new Stopwatch(true))->start('load');
        $conditions = static fn (array $conditions): array => array_map(static fn (Filter\Condition $c): array => [$c->prop, $c->op->value, $c->value], $conditions);
        $reply = $this->script('search', [$this->key('keys')], [
            $this->prefix,
            $mode,
            $from,
            $to,
            $maxHops,
            $weightProp ?? '',
            $costProp ?? '',
            null === $maxCost ? '' : (string) $maxCost,
            $limit,
            json_encode(['e' => $conditions($filter->edges), 'n' => $conditions($filter->nodes), 'x' => $filter->exemptStart], \JSON_THROW_ON_ERROR),
            $this->budget,
        ]);
        if (!is_array($reply) || !is_array($reply[3] ?? null)) {
            throw new \UnexpectedValueException('The graph search script returned something unexpected');
        }
        [$status, $expanded, $work, $result] = $reply;
        $this->lastLoad = new Profile\GraphLoad($load->stop()->getDuration(), max(0, Support\Value::int($expanded)), max(0, Support\Value::int($work)));

        return 'ok' === $status ? array_values($result) : null;
    }

    /**
     * For FrontierExploration: the edges leaving the nodes in $ids, or with
     * Direction::In, the edges into the nodes.
     *
     * Each edge comes with the edge properties the scope reads.
     *
     * @param list<string> $ids
     *   qualified ids, each in $keys
     * @param array<string, string> $keys
     *   qualified id => key; the far nodes' keys are added
     *
     * @return list<EdgeRow>
     *   [near, far, edge properties]
     */
    private function step(array $ids, array &$keys, Algorithm\Search\SearchScope $scope): array
    {
        $edgeFields = $scope->edgeFields();
        $rows = [];
        foreach (array_chunk($ids, self::CHUNK * 2) as $chunk) {
            if (Traversal\Direction::In === $scope->direction) {
                array_push($rows, ...$this->inbound($chunk, $keys, $edgeFields));
                continue;
            }
            $hashes = $this->batch(function (\Redis|\RedisCluster $redis) use ($chunk, $keys): void {
                foreach ($chunk as $id) {
                    $redis->hGetAll($this->key('o', $keys[$id]));
                }
            });
            $edges = array_map(static fn (mixed $hash): array => self::edgeMap($hash, $edgeFields), $hashes);
            $ends = $this->learn($edges, $keys);
            foreach ($chunk as $i => $source) {
                foreach ($edges[$i] as $target => $props) {
                    $rows[] = [$source, $ends[(int) $target], $props];
                }
            }
        }

        return $rows;
    }

    /**
     * Returns the edges into the nodes in $ids, each as [node, the edge start
     * node, the edge $edgeFields properties], which is the direction a
     * backwards search steps.
     *
     * @param list<string> $ids
     *   qualified ids, each in $keys
     * @param array<string, string> $keys
     *   qualified id => key; the start nodes' keys are added
     * @param list<string> $edgeFields
     *
     * @return list<EdgeRow>
     */
    private function inbound(array $ids, array &$keys, array $edgeFields): array
    {
        $sets = $this->batch(function (\Redis|\RedisCluster $redis) use ($ids, $keys): void {
            foreach ($ids as $id) {
                $redis->sMembers($this->key('i', $keys[$id]));
            }
        });
        $sets = array_map(static fn (mixed $set): array => array_fill_keys(array_map(Support\Value::string(...), is_array($set) ? array_values($set) : []), true), $sets);
        $sources = $this->learn($sets, $keys);

        $pairs = [];
        foreach ($ids as $i => $node) {
            foreach (array_map(static fn (int|string $key): string => $sources[(int) $key], array_keys($sets[$i])) as $source) {
                $pairs[] = [$node, $source];
            }
        }
        if ([] === $edgeFields) {
            return array_map(static fn (array $pair): array => [$pair[0], $pair[1], []], $pairs);
        }

        $values = $this->batch(function (\Redis|\RedisCluster $redis) use ($pairs, $keys, $edgeFields): void {
            foreach ($pairs as [$node, $source]) {
                $redis->hMGet($this->key('o', $keys[$source]), array_map(static fn (string $prop): string => "{$keys[$node]}|{$prop}", $edgeFields));
            }
        });
        $rows = [];
        foreach ($pairs as $k => [$node, $source]) {
            $props = [];
            foreach ($edgeFields as $prop) {
                $json = is_array($values[$k]) ? ($values[$k]["{$keys[$node]}|{$prop}"] ?? null) : null;
                if (is_string($json)) {
                    $props[$prop] = self::decodeValue($json);
                }
            }
            $rows[] = [$node, $source, $props];
        }

        return $rows;
    }

    /**
     * Returns the qualified ids for the keys of every map in $maps (each map is
     * keyed by node key), and adds the id of each key to $keys.
     *
     * @param list<array<array-key, mixed>> $maps
     * @param array<string, string> $keys
     *   qualified id => key
     *
     * @return array<int, string>
     *   key => qualified id
     */
    private function learn(array $maps, array &$keys): array
    {
        $mapKeys = array_merge(...array_map(array_keys(...), [[], ...$maps]))
            |> (static fn (array $keys): array => array_map(strval(...), $keys))
            |> array_unique(...)
            |> array_values(...);
        $ids = $this->idsOf($mapKeys);
        foreach ($ids as $key => $id) {
            $keys[$id] = (string) $key;
        }

        return $ids;
    }

    /**
     * The properties $fields of the nodes in $ids (known to exist), for the
     * filter and the terminals.
     *
     * @param list<string> $ids
     *   qualified ids, each in $keys
     * @param array<string, string> $keys
     *   qualified id => key
     * @param list<string> $fields
     *
     * @return array<string, array<string,mixed>>
     *   qualified id => properties
     */
    private function nodeFields(array $ids, array $keys, array $fields): array
    {
        if ([] === $fields) {
            return array_fill_keys($ids, []);
        }

        $found = [];
        foreach (array_chunk($ids, self::CHUNK * 2) as $chunk) {
            $values = $this->batch(function (\Redis|\RedisCluster $redis) use ($chunk, $keys, $fields): void {
                foreach ($chunk as $id) {
                    $redis->hMGet($this->key('n', $keys[$id]), $fields);
                }
            });
            foreach ($chunk as $i => $id) {
                $props = [];
                foreach (is_array($values[$i] ?? null) ? $values[$i] : [] as $field => $json) {
                    if (is_string($json)) {
                        $props[Support\Value::string($field)] = self::decodeValue($json);
                    }
                }
                $found[$id] = $props;
            }
        }

        return $found;
    }

    /**
     * The full data of the nodes and edges a search found, in one pipelined
     * round trip: the hash of each node, and the out-hash of the start node of
     * each edge.
     *
     * @param list<string> $ids
     * @param list<array{0: string, 1: string}> $edges
     */
    private function routeData(array $ids, array $edges): Algorithm\Search\Route\RouteData
    {
        $sources = array_column($edges, 0) |> array_unique(...) |> array_values(...);
        $keys = $this->keysOf([...$ids, ...$sources, ...array_column($edges, 1)] |> array_unique(...) |> array_values(...));

        $replies = $this->batch(function (\Redis|\RedisCluster $redis) use ($ids, $sources, $keys): void {
            foreach ($ids as $id) {
                $redis->hGetAll($this->key('n', $keys[$id]));
            }
            foreach ($sources as $source) {
                $redis->hGetAll($this->key('o', $keys[$source]));
            }
        });
        $nodes = $out = $found = [];
        foreach ($ids as $i => $id) {
            $nodes[$id] = $this->nodeOf($id, self::decode($replies[$i]));
        }
        foreach ($sources as $i => $source) {
            $out[$source] = self::edgeMap($replies[count($ids) + $i]);
        }
        foreach ($edges as [$from, $to]) {
            $found["{$from}\0{$to}"] = $this->edgeOf($from, $to, $out[$from][$keys[$to]] ?? []);
        }

        return new Algorithm\Search\Route\RouteData($nodes, $found);
    }

    /**
     * Returns the key of every node.
     *
     * @return array<string, string>
     *   qualified id => key
     */
    private function nodeKeys(): array
    {
        $keys = $this->redis->hGetAll($this->key('keys'));

        return is_array($keys) ? array_combine(array_map(strval(...), array_keys($keys)), array_map(Support\Value::string(...), array_values($keys))) : [];
    }

    /**
     * Returns the keys of the ids in $ids that are nodes, in the order of $ids.
     *
     * @param list<string> $ids
     *   qualified ids
     *
     * @return array<string, string>
     *   qualified id => key
     */
    private function keysOf(array $ids): array
    {
        $keys = [];
        foreach ($this->lookUp('keys', $ids) as $i => $key) {
            $keys[$ids[$i]] = $key;
        }

        return $keys;
    }

    /**
     * Returns the qualified ids for the keys in $keys that belong to nodes, in
     * the order of $keys.
     *
     * @param list<string> $keys
     *
     * @return array<int, string>
     *   key => qualified id
     */
    private function idsOf(array $keys): array
    {
        $ids = [];
        foreach ($this->lookUp('ids', $keys) as $i => $id) {
            $ids[(int) $keys[$i]] = $id;
        }

        return $ids;
    }

    /**
     * Looks up $fields in the hash P:keys or P:ids, one chunk at a time, and
     * returns the values of the fields that exist.
     *
     * @param list<string> $fields
     *
     * @return array<int, string>
     *   keyed by the field index in $fields
     */
    private function lookUp(string $hash, array $fields): array
    {
        $found = [];
        foreach (array_chunk($fields, self::CHUNK * 2, true) as $chunk) {
            $values = $this->redis->hMGet($this->key($hash), array_values($chunk));
            foreach ($chunk as $i => $field) {
                $value = is_array($values) ? ($values[$field] ?? false) : false;
                if (is_string($value)) {
                    $found[$i] = $value;
                }
            }
        }

        return $found;
    }

    /**
     * Builds a Redis key of the graph.
     *
     * A key that belongs to the graph as a whole is P:<kind> (`nodes` is from
     * the earlier layout: see ensureSchema()). A key that belongs to a node (by
     * the node key) or a saved path is P:<kind>:<id>.
     */
    private function key(string $kind, string $id = ''): string
    {
        return in_array($kind, ['keys', 'ids', 'seq', 'paths', 'nodes'], true) ? "{$this->prefix}:{$kind}" : "{$this->prefix}:{$kind}:{$id}";
    }

    /**
     * @return list<string>
     */
    private function members(string $set, string $id = ''): array
    {
        $members = $this->redis->sMembers($this->key($set, $id));

        return is_array($members) ? array_map(strval(...), $members) : [];
    }

    /**
     * Sends the commands that $queue issues in one round trip: as a pipeline,
     * or as a MULTI/EXEC when $atomic is true.
     *
     * On a cluster, phpredis has no pipeline, so a MULTI/EXEC is always used.
     * The keys share a slot, so the transaction runs on one node.
     *
     * @param \Closure(\Redis|\RedisCluster): void $queue
     *
     * @return list<mixed>
     *   the reply to each command
     */
    private function batch(\Closure $queue, bool $atomic = false): array
    {
        $redis = $this->redis;
        if ($redis instanceof \Redis && !$atomic) {
            $redis->pipeline();
        } else {
            $redis->multi();
        }
        $queue($redis);
        $replies = $redis->exec();

        return is_array($replies) ? array_values($replies) : throw new \RuntimeException('Redis did not run the batch: ' . ($redis->getLastError() ?? 'no reason given'));
    }

    /**
     * Runs a script from lua/, by SHA-1 once the server has the script.
     *
     * A script error raised as `GRAPH <message>` is a mistake by the caller
     * (such as an unknown node, or a node on a saved path), and becomes an
     * \InvalidArgumentException.
     *
     * @param list<string> $keys
     * @param list<string|int> $args
     */
    private function script(string $name, array $keys, array $args): mixed
    {
        if (!isset(self::$scripts[$name])) {
            $source = file_get_contents(__DIR__ . "/lua/{$name}.lua");
            self::$scripts[$name] = [$source, sha1($source)];
        }
        [$source, $sha] = self::$scripts[$name];
        $argv = [...$keys, ...array_map(strval(...), $args)];

        $missing = false;
        $reply = $this->call($name, static fn (\Redis|\RedisCluster $redis): mixed => $redis->evalSha($sha, $argv, count($keys)), $missing);

        return $missing ? $this->call($name, static fn (\Redis|\RedisCluster $redis): mixed => $redis->eval($source, $argv, count($keys)), $missing) : $reply;
    }

    /**
     * Makes a script call.
     *
     * A script error becomes an exception: phpredis throws some errors and
     * returns false for others, depending on the version and the client class.
     * Sets $missing when the server does not have the script.
     *
     * @param \Closure(\Redis|\RedisCluster): mixed $call
     */
    private function call(string $name, \Closure $call, bool &$missing): mixed
    {
        $redis = $this->redis;
        $redis->clearLastError();
        try {
            $reply = $call($redis);
            $error = $redis->getLastError();
        } catch (\RedisException|\RedisClusterException $e) {
            $reply = null;
            $error = $e->getMessage();
        }
        $redis->clearLastError();

        if (null === $error) {
            return $reply;
        }
        if (str_starts_with($error, 'NOSCRIPT')) {
            $missing = true;

            return null;
        }
        if (1 === preg_match('/\bGRAPH (.*)$/s', $error, $m)) {
            throw new \InvalidArgumentException($m[1]);
        }

        throw new \RuntimeException("Graph script {$name} failed: {$error}");
    }

    /**
     * @param array<string,mixed> $props
     *
     * @return array<string,string>
     *   property => the property value as JSON
     */
    private static function encode(array $props): array
    {
        return array_map(static fn (mixed $value): string => json_encode($value, \JSON_THROW_ON_ERROR | \JSON_PRESERVE_ZERO_FRACTION | \JSON_UNESCAPED_UNICODE | \JSON_UNESCAPED_SLASHES), $props);
    }

    /**
     * @param array<string,string> $fields
     *
     * @return list<string>
     *   name, value, name, value...
     */
    private static function flat(array $fields): array
    {
        $flat = [];
        foreach ($fields as $name => $value) {
            array_push($flat, $name, $value);
        }

        return $flat;
    }

    /**
     * Decodes a hash of JSON values back into properties.
     *
     * @return array<string,mixed>
     */
    private static function decode(mixed $hash): array
    {
        $props = [];
        foreach (is_array($hash) ? $hash : [] as $field => $json) {
            $props[(string) $field] = self::decodeValue($json);
        }

        return $props;
    }

    private static function decodeValue(mixed $json): mixed
    {
        return is_string($json) ? json_decode($json, true, 512, \JSON_THROW_ON_ERROR) : null;
    }

    /**
     * Decodes the edge hash of a node (P:o:<key>) into target node key =>
     * properties, or only the properties named in $only.
     *
     * PHP turns each numeric key into an int key. A field is split at the
     * first `|`, because a node key (a number) never contains `|`, and a
     * property name may.
     *
     * @param list<string>|null $only
     *
     * @return array<array-key, array<string,mixed>>
     */
    private static function edgeMap(mixed $hash, ?array $only = null): array
    {
        $wanted = null === $only ? null : array_flip($only);
        $edges = [];
        foreach (is_array($hash) ? $hash : [] as $field => $json) {
            $bar = strpos((string) $field, '|');
            if (false === $bar) {
                continue;
            }
            [$target, $prop] = [substr((string) $field, 0, $bar), substr((string) $field, $bar + 1)];
            if ('' === $prop) {
                $edges[$target] ??= [];
            } elseif (null === $wanted || isset($wanted[$prop])) {
                $edges[$target][$prop] = self::decodeValue($json);
            }
        }

        return $edges;
    }
}
