--TEST--
Async pool: a connection whose reply was not fully read never serves the next command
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

/* The first request on the first connection gets $cut, then the rest of the
 * reply once the client gave up on it. Everything else gets "mine". */
function run(string $cut, string $rest, string $mode, bool $pooled, callable $command): string
{
    $fake = new FakeRedis(function ($conn, $index, $request, $fake) use ($cut, $rest) {
        if (count($fake->received) > 1) {
            @fwrite($conn, "$4\r\nmine\r\n");
            return;
        }
        if ($cut !== '') {
            fwrite($conn, $cut);
        }
        delay(300);
        @fwrite($conn, $rest);
    });

    $options = $mode === 'timeout' ? ['readTimeout' => 0.1] : [];
    if ($pooled) {
        $redis = $fake->pool(options: $options);
    } else {
        $redis = new Redis(['host' => '127.0.0.1', 'port' => $fake->port] + $options);
    }

    $reader = spawn(function () use ($redis, $command) {
        try {
            $command($redis);
            return 'no exception';
        } catch (Throwable $e) {
            return 'failed';
        }
    });
    if ($mode === 'cancel') {
        while ($fake->received === []) {
            delay(5);
        }
        delay(100);
        $reader->cancel();
    }
    $outcome = await($reader);
    if ($pooled) {
        $outcome .= ', idle ' . $redis->getPool()->idleCount();
    }

    /* The rest has arrived by now: a reused connection would answer with it. */
    delay(350);
    for ($i = 0; $i < 2; $i++) {
        $outcome .= ', ' . await(spawn(function () use ($redis) {
            try {
                return var_export($redis->get('k'), true);
            } catch (Throwable $e) {
                return $e->getMessage();
            }
        }));
    }
    $fake->stop();

    return $outcome;
}

$eval = fn ($r) => $r->eval('return 1');
$raw = fn ($r) => $r->rawCommand('GET', 'a');
$scan = function ($r) { $it = null; return $r->scan($it); };
$xinfo = fn ($r) => $r->xInfo('STREAM', 's');
$pipeline = fn ($r) => $r->pipeline()->get('a')->eval('return 1')->get('b')->exec();

$cases = [
    'eval, nothing'         => [$eval, '', "$6\r\nSECRET\r\n"],
    'eval, type byte'       => [$eval, '$', "6\r\nSECRET\r\n"],
    'eval, half a length'   => [$eval, '$1', "0\r\nSECRETDATA\r\n"],
    'eval, bulk body'       => [$eval, "$6\r\nSEC", "RET\r\n"],
    'eval, status line'     => [$eval, "+SEC", "RET\r\n"],
    'eval, array header'    => [$eval, "*2\r\n", ":1\r\n$6\r\nSECRET\r\n"],
    'eval, array element'   => [$eval, "*2\r\n$6\r\nSEC", "RET\r\n:1\r\n"],
    'eval, between elements'=> [$eval, "*2\r\n:1\r\n", "$6\r\nSECRET\r\n"],
    'eval, nested array'    => [$eval, "*2\r\n*2\r\n:1\r\n", "$6\r\nSECRET\r\n:1\r\n"],
    'eval, nested bulk'     => [$eval, "*2\r\n*2\r\n:1\r\n$6\r\nSEC", "RET\r\n:1\r\n"],
    'eval, nested error'    => [$eval, "*2\r\n*2\r\n:1\r\n-ERR", " SECRET\r\n:1\r\n"],
    'rawCommand, nothing'   => [$raw, '', "$6\r\nSECRET\r\n"],
    'rawCommand, bulk body' => [$raw, "$6\r\nSEC", "RET\r\n"],
    'scan, nothing'         => [$scan, '', "*2\r\n$1\r\n0\r\n*1\r\n$6\r\nSECRET\r\n"],
    'scan, cursor'          => [$scan, "*2\r\n$1\r\n", "0\r\n*1\r\n$6\r\nSECRET\r\n"],
    'scan, keys'            => [$scan, "*2\r\n$1\r\n0\r\n*2\r\n$6\r\nSEC", "RET\r\n$1\r\na\r\n"],
    'xinfo, value'          => [$xinfo, "*2\r\n$6\r\nlength\r\n", ":7\r\n"],
    'pipeline, second'      => [$pipeline, "$1\r\na\r\n", "$6\r\nSECRET\r\n$1\r\nb\r\n"],
    'pipeline, nested'      => [$pipeline, "$1\r\na\r\n*2\r\n*1\r\n", "$6\r\nSECRET\r\n:1\r\n$1\r\nb\r\n"],
];

$runs = [];
foreach (['cancel', 'timeout'] as $mode) {
    foreach ([true, false] as $pooled) {
        foreach ($cases as $name => [$command, $cut, $rest]) {
            $label = "$mode, " . ($pooled ? 'pooled' : 'unpooled') . ", $name";
            $runs[$label] = spawn(fn () => run($cut, $rest, $mode, $pooled, $command));
        }
    }
}

$groups = [];
foreach ($runs as $label => $run) {
    [$mode, $kind, $name] = explode(', ', $label, 3);
    $expected = 'failed' . ($kind === 'pooled' ? ', idle 0' : '') . ", 'mine', 'mine'";
    $outcome = await($run);
    $groups["$mode, $kind"][] = $outcome === $expected;
    if ($outcome !== $expected) {
        echo "$label: $outcome\n";
    }
}
foreach ($groups as $label => $results) {
    echo "$label: ", count(array_filter($results)), ' of ', count($results), "\n";
}

/* No read fails here: the parser gives up on a reply it does not know and leaves
 * the rest unread, buffered or still on its way. */
echo "-- unexpected reply\n";
foreach (['buffered' => 0, 'late' => 100] as $label => $delay) {
    foreach (['eval' => [$eval, '%1'], 'scan' => [$scan, '*3']] as $name => [$command, $header]) {
        $fake = new FakeRedis(function ($conn, $index, $request, $fake) use ($delay, $header) {
            if (count($fake->received) > 1) {
                @fwrite($conn, "$4\r\nmine\r\n");
                return;
            }
            fwrite($conn, "$header\r\n" . ($delay ? '' : "$6\r\nSECRET\r\n:1\r\n"));
            delay($delay);
            @fwrite($conn, $delay ? "$6\r\nSECRET\r\n:1\r\n" : '');
        });
        $redis = $fake->pool();
        await(spawn(function () use ($redis, $command) {
            try {
                $command($redis);
            } catch (RedisException) {
            }
        }));
        delay(150);
        echo "$name, $label: ", var_export(await(spawn(fn () => $redis->get('k'))), true), "\n";
        $fake->stop();
    }
}

/* The main script borrows from the pool like any coroutine. */
echo "-- main script\n";
$fake = new FakeRedis(function ($conn, $index) {
    if ($index === 0) {
        fwrite($conn, "*2\r\n:1\r\n");
        delay(200);
    }
    @fwrite($conn, $index === 0 ? "$6\r\nSECRET\r\n" : "$4\r\nmine\r\n");
});
$redis = $fake->pool(options: ['readTimeout' => 0.1]);
try {
    $redis->eval('return 1');
} catch (RedisException) {
}
delay(200);
echo var_export($redis->get('k'), true), "\n";
$fake->stop();

/* EXEC cut inside a nested reply: the transaction state goes with the link. */
echo "-- multi\n";
$fake = new FakeRedis(function ($conn, $index, $request) {
    if ($index > 0) {
        fwrite($conn, "$4\r\nmine\r\n");
    } elseif (str_contains($request, 'MULTI')) {
        fwrite($conn, "+OK\r\n");
    } elseif (str_contains($request, 'EXEC')) {
        fwrite($conn, "*2\r\n*2\r\n:1\r\n");
        delay(300);
        @fwrite($conn, "$6\r\nSECRET\r\n:1\r\n");
    } else {
        @fwrite($conn, "+QUEUED\r\n");
    }
});
$redis = $fake->pool(options: ['readTimeout' => 0.1]);
await(spawn(function () use ($redis) {
    try {
        $redis->multi()->eval('return 1')->incr('n')->exec();
        echo "no exception\n";
    } catch (RedisException $e) {
        echo "failed\n";
    }
    delay(350);
    var_dump($redis->getMode() === Redis::ATOMIC, $redis->get('k'));
}));
$fake->stop();
echo "Done\n";
?>
--EXPECT--
cancel, pooled: 19 of 19
cancel, unpooled: 19 of 19
timeout, pooled: 19 of 19
timeout, unpooled: 19 of 19
-- unexpected reply
eval, buffered: 'mine'
scan, buffered: 'mine'
eval, late: 'mine'
scan, late: 'mine'
-- main script
'mine'
-- multi
failed
bool(true)
string(4) "mine"
Done
