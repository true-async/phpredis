--TEST--
Async pool: a cancellation inside a Redis read reaches the caller as itself and the link is dropped
--SKIPIF--
<?php
require_once __DIR__ . '/inc/async_redis_pool_test.inc';
AsyncRedisPoolTest::skipIfNoAsync();
AsyncRedisPoolTest::skipIfNoRedis();
?>
--FILE--
<?php
require_once __DIR__ . '/inc/fake_redis.inc';

use function Async\spawn;
use function Async\await;
use function Async\delay;

$cases = [
    'get'              => ['', fn ($r) => $r->get('a')],
    'get, bulk body'   => ["$6\r\nSEC", fn ($r) => $r->get('a')],
    'mget, header'     => ["*3\r\n", fn ($r) => $r->mget(['a', 'b', 'c'])],
    'mget, element'    => ["*3\r\n$1\r\na\r\n$6\r\nSEC", fn ($r) => $r->mget(['a', 'b', 'c'])],
    'eval'             => ['', fn ($r) => $r->eval('return 1')],
    'eval, length'     => ['$1', fn ($r) => $r->eval('return 1')],
    'eval, bulk body'  => ["$6\r\nSEC", fn ($r) => $r->eval('return 1')],
    'eval, nested'     => ["*2\r\n*2\r\n:1\r\n", fn ($r) => $r->eval('return 1')],
    'eval, error line' => ["*2\r\n-ERR", fn ($r) => $r->eval('return 1')],
    'scan'             => ["*2\r\n", function ($r) { $it = null; return $r->scan($it); }],
    'subscribe'        => ['', fn ($r) => $r->subscribe(['ch'], fn () => null)],
    'pipeline'         => ["$1\r\na\r\n", fn ($r) => $r->pipeline()->get('a')->get('b')->eval('return 1')->exec()],
];

foreach ($cases as $name => [$cut, $command]) {
    $fake = new FakeRedis(function ($conn, $index) use ($cut) {
        fwrite($conn, $index > 0 ? "$4\r\nmine\r\n" : $cut);
    });
    $redis = $fake->pool();
    $reason = new Async\AsyncCancellation('client left');
    $reader = spawn(function () use ($redis, $command, $reason) {
        try {
            $command($redis);
            return 'no exception';
        } catch (Throwable $e) {
            return $e === $reason && $e->getPrevious() === null
                ? 'the cancellation itself' : get_class($e) . ': ' . $e->getMessage();
        }
    });
    while ($fake->received === []) {
        delay(5);
    }
    delay(30);
    $reader->cancel($reason);
    echo "$name: ", await($reader), ', active ', $redis->getPool()->activeCount(),
        ', idle ', $redis->getPool()->idleCount(),
        ', next ', var_export(await(spawn(fn () => $redis->get('k'))), true), "\n";
    $fake->stop();
}

/* Not a cancellation: a timeout stays a RedisException. */
$fake = new FakeRedis(fn () => null);
$redis = $fake->pool(options: ['readTimeout' => 0.05]);
await(spawn(function () use ($redis) {
    foreach (['get' => fn () => $redis->get('a'), 'eval' => fn () => $redis->eval('return 1')] as $name => $command) {
        try {
            $command();
        } catch (RedisException $e) {
            echo "$name timed out: ", preg_replace('/ to .*/', '', $e->getMessage()), "\n";
        }
    }
}));
$fake->stop();
echo "Done\n";
?>
--EXPECT--
get: the cancellation itself, active 0, idle 0, next 'mine'
get, bulk body: the cancellation itself, active 0, idle 0, next 'mine'
mget, header: the cancellation itself, active 0, idle 0, next 'mine'
mget, element: the cancellation itself, active 0, idle 0, next 'mine'
eval: the cancellation itself, active 0, idle 0, next 'mine'
eval, length: the cancellation itself, active 0, idle 0, next 'mine'
eval, bulk body: the cancellation itself, active 0, idle 0, next 'mine'
eval, nested: the cancellation itself, active 0, idle 0, next 'mine'
eval, error line: the cancellation itself, active 0, idle 0, next 'mine'
scan: the cancellation itself, active 0, idle 0, next 'mine'
subscribe: the cancellation itself, active 0, idle 0, next 'mine'
pipeline: the cancellation itself, active 0, idle 0, next 'mine'
get timed out: read error on connection
eval timed out: socket error on read socket
Done
