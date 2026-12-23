--TEST--
Async mux: XREAD and XREADGROUP with BLOCK do not hold up the commands sharing the lane
--SKIPIF--
<?php
require_once __DIR__ . '/inc/async_redis_pool_test.inc';
AsyncRedisPoolTest::skip();
?>
--FILE--
<?php
require_once __DIR__ . '/inc/async_redis_pool_test.inc';

use function Async\spawn;
use function Async\await;
use function Async\delay;

$stream = AsyncRedisPoolTest::key('stream');
$k = AsyncRedisPoolTest::key('xread');
$admin = new Redis();
$admin->connect(AsyncRedisPoolTest::host(), AsyncRedisPoolTest::port());
$admin->del($stream);
$admin->xGroup('CREATE', $stream, 'BLOCK', '0', true);
$admin->set($k, 'v');

$commands = [
    'xRead BLOCK' => fn ($r) => $r->xRead([$stream => '$'], 1, 500),
    'xReadGroup BLOCK' => fn ($r) => $r->xReadGroup('BLOCK', 'me', [$stream => '>'], 1, 500),
    'rawCommand XREAD BLOCK' => fn ($r) => $r->rawCommand('XREAD', 'BLOCK', '500', 'STREAMS', $stream, '$'),
];
foreach ($commands as $name => $command) {
    $redis = AsyncRedisPoolTest::poolFactory(max: 4, mux: 1);
    $order = [];
    $blocked = spawn(function () use ($redis, $command, &$order) {
        $command($redis);
        $order[] = 'blocked';
    });
    delay(50);
    await(spawn(function () use ($redis, $k, &$order) {
        $order[] = 'get ' . $redis->get($k);
    }));
    await($blocked);
    echo "$name: ", implode(', ', $order), "\n";
}

/* Without BLOCK they answer at once and stay on the lane: no checkout. */
$redis = AsyncRedisPoolTest::poolFactory(max: 4, mux: 1);
$admin->xAdd($stream, '1-1', ['f' => 'v']);
await(spawn(function () use ($redis, $stream) {
    echo 'xRead: ', json_encode($redis->xRead([$stream => '0'])[$stream]), "\n";
    echo 'xRead COUNT: ', count($redis->xRead([$stream => '0'], 1)), "\n";
    echo 'checkout connections: ', $redis->getPool()->count(), "\n";
}));
$admin->del($stream, $k);
echo "Done\n";
?>
--EXPECT--
xRead BLOCK: get v, blocked
xReadGroup BLOCK: get v, blocked
rawCommand XREAD BLOCK: get v, blocked
xRead: {"1-1":{"f":"v"}}
xRead COUNT: 1
checkout connections: 0
Done
