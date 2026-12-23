<?php
/* A scripted Redis peer on a local port, for replies a live server cannot be
 * made to cut or delay at an exact byte. */

use function Async\spawn;

class FakeRedis
{
    public int $port;
    /** Connections accepted so far. */
    public int $accepted = 0;
    /** @var string[] Everything received, one entry per read. */
    public array $received = [];

    private $listener;
    /** @var Async\Coroutine[] The acceptor and one per connection. */
    private array $coroutines = [];

    /* $serve($conn, $index, $request, $fake) is called for every request read
     * from the connection number $index (from 0) and writes the reply itself.
     * Requests are told apart by reads, so a client must wait for each reply. */
    public function __construct(callable $serve)
    {
        $this->listener = stream_socket_server('tcp://127.0.0.1:0');
        $this->port = (int)substr(strrchr(stream_socket_get_name($this->listener, false), ':'), 1);
        $this->coroutines[] = spawn(function () use ($serve) {
            while ($conn = @stream_socket_accept($this->listener, 60)) {
                $index = $this->accepted++;
                $this->coroutines[] = spawn(function () use ($conn, $index, $serve) {
                    while (is_resource($conn)) {
                        $request = @fread($conn, 65536);
                        if ($request === '' || $request === false) {
                            break;
                        }
                        $this->received[] = $request;
                        $serve($conn, $index, $request, $this);
                    }
                });
            }
        });
    }

    /* Closes the port, so later connects are refused. The script does not end
     * while a client left open keeps a connection waiting. */
    public function stop(): void
    {
        foreach ($this->coroutines as $coroutine) {
            $coroutine->cancel();
        }
        Async\delay(1);
        fclose($this->listener);
    }

    /* A pooled client of this server. */
    public function pool(int $max = 1, int $mux = 0, array $options = []): Redis
    {
        return new Redis($options + [
            'host' => '127.0.0.1',
            'port' => $this->port,
            'pool' => ['enabled' => true, 'max' => $max, 'mux' => $mux],
        ]);
    }
}
