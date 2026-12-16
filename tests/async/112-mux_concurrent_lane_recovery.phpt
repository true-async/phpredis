--TEST--
Async mux: concurrent commands wait for a lane another coroutine is reconnecting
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

$admin = new Redis();
$admin->connect(AsyncRedisPoolTest::host(), AsyncRedisPoolTest::port());
$k = AsyncRedisPoolTest::key('concurrent_recovery');
$admin->set($k, 'v');

$redis = AsyncRedisPoolTest::poolFactory(max: 8, mux: 4);

/* Spread four concurrent commands over four lanes and remember their CLIENT IDs. */
$lanes = await(spawn(function () use ($redis) {
    $jobs = [];
    for ($i = 0; $i < 4; $i++) {
        $jobs[] = spawn(fn () => $redis->client('id'));
    }

    $ids = [];
    foreach ($jobs as $job) {
        $ids[] = await($job);
    }

    return array_values(array_unique($ids));
}));

foreach ($lanes as $id) {
    $admin->rawCommand('CLIENT', 'KILL', 'ID', (string) $id);
}
echo 'lanes killed: ', count($lanes), "\n";

/* More commands than lanes: pickers beyond the first wave must wait for a
 * reconnect they do not own instead of failing with "no multiplex lane". */
$jobs = [];
for ($i = 0; $i < 20; $i++) {
    $jobs[] = spawn(fn () => $redis->eval('return 1', [], 0));
}

$ok = 0;
$errors = 0;
foreach ($jobs as $job) {
    try {
        $ok += await($job) === 1 ? 1 : 0;
    } catch (Throwable) {
        $errors++;
    }
}
echo "eval ok: $ok err: $errors\n";

$jobs = [];
for ($i = 0; $i < 20; $i++) {
    $jobs[] = spawn(fn () => $redis->get($k));
}

$ok = 0;
$errors = 0;
foreach ($jobs as $job) {
    try {
        $ok += await($job) === 'v' ? 1 : 0;
    } catch (Throwable) {
        $errors++;
    }
}
echo "get ok: $ok err: $errors\n";

$admin->del($k);
echo "Done\n";
?>
--EXPECT--
lanes killed: 4
eval ok: 20 err: 0
get ok: 20 err: 0
Done
