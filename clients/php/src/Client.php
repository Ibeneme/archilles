<?php

declare(strict_types=1);

namespace Archilles;

class ArchillesException extends \RuntimeException {}
/** The server no longer knows this session. */
class GoneException extends ArchillesException {}
class RefusedException extends ArchillesException {}
class TimeoutException extends ArchillesException {}
/** The request never completed. */
class NetworkException extends ArchillesException {}

/** Wrap bytes in this to send them as binary. Binary data also arrives in it. */
final class Bytes
{
    public function __construct(public readonly string $data) {}
}

/** Client for Archilles servers over plain HTTP. See PROTOCOL.md. JSON objects arrive as arrays. */
final class Client
{
    public ?string $id = null;
    private string $base;
    private ?string $token = null;
    private int $received = 0;
    private int $nextAck = 0;
    private bool $stopped = false;
    private array $handlers = [];
    private array $acks = [];
    private array $saved = [];
    private array $streams = [];
    private array $inbox = [];
    private ?int $maxBytes = null;
    private \CurlHandle $curl;

    public function __construct(string $url, private float $timeout = 5)
    {
        $this->base = preg_replace('/^ws/', 'http', $url);
        $this->curl = curl_init();
    }

    /** What the handler returns is the reply if the server asked for one. */
    public function on(string $name, callable $fn): void
    {
        $this->handlers[$name][] = $fn;
    }

    /** Runs when connected, also after every reconnect. */
    public function onJoin(callable $fn): void
    {
        $this->on("\0join", $fn);
    }

    /** Runs when the connection drops. */
    public function onDrop(callable $fn): void
    {
        $this->on("\0drop", $fn);
    }

    /** Runs with ['from' => id, 'data' => data] for a message from one person in the same room. */
    public function onDirect(callable $fn): void
    {
        $this->on("\0direct", $fn);
    }

    public function join(): void
    {
        $this->token = $this->id = null;
        $this->received = 0;
        $this->inbox = [];
        $deadline = microtime(true) + $this->timeout;
        while ($this->id === null) {
            $this->step($deadline);
        }
    }

    public function send(string $name, mixed $data = null): void
    {
        $this->deliver([$name, $data]);
    }

    public function ask(string $name, mixed $data = null, ?float $timeout = null): mixed
    {
        $ack = ++$this->nextAck;
        $deadline = microtime(true) + ($timeout ?? $this->timeout);
        $this->deliver([$name, $data, $ack]);
        while (!array_key_exists($ack, $this->acks)) {
            $this->step($deadline);
        }
        $value = $this->acks[$ack];
        unset($this->acks[$ack]);
        if ($value instanceof ArchillesException) {
            throw $value;
        }
        return $value;
    }

    /**
     * Returns the message number once the server has saved it.
     * After a TimeoutException, call it again with the same id: the message is never saved twice.
     */
    public function save(string $stream, mixed $data = null, ?string $id = null, float $timeout = 15): int
    {
        $id ??= bin2hex(random_bytes(16));
        $deadline = microtime(true) + $timeout;
        while (!array_key_exists($id, $this->saved)) {
            try {
                if ($this->token === null) {
                    $this->join();
                }
                if ($this->maxBytes !== null && strlen(self::json([6, $stream, $id, $data])) > $this->maxBytes) {
                    throw new \LengthException("too large: the server allows $this->maxBytes bytes");
                }
                $this->deliver([6, $stream, $id, $data]);
                $retryAt = min(microtime(true) + 5, $deadline);
                while (!array_key_exists($id, $this->saved)) {
                    $this->step($retryAt);
                }
            } catch (RefusedException $e) {
                throw $e;
            } catch (ArchillesException $e) {
                if (microtime(true) >= $deadline) {
                    throw $e;
                }
                usleep(200000);
            }
        }
        $seq = $this->saved[$id];
        unset($this->saved[$id]);
        return $seq ?? throw new RefusedException("not allowed to save to $stream");
    }

    /** Calls $fn($data, $number) for saved messages after $after, then for live ones, during listen(). */
    public function follow(string $stream, callable $fn, int $after = 0): void
    {
        $this->streams[$stream] = ['last' => $after, 'seen' => $after, 'syncing' => false, 'fn' => $fn];
        if ($this->token !== null) {
            $this->sync($stream);
        }
    }

    /** Runs handlers and reconnects until stop() is called from one of them. For command-line scripts. */
    public function listen(): void
    {
        $this->stopped = false;
        $failures = 0;
        while (!$this->stopped) {
            try {
                if ($this->token === null) {
                    $this->join();
                }
                $this->step(microtime(true) + 30);
                $failures = 0;
            } catch (RefusedException $e) {
                throw $e;
            } catch (TimeoutException) {
                continue;
            } catch (ArchillesException) {
                $this->lost();
                usleep((int) (min(10, 0.25 * 2 ** min($failures++, 6)) * random_int(500000, 1000000)));
            }
        }
    }

    public function stop(): void
    {
        $this->stopped = true;
    }

    public function leave(): void
    {
        try {
            if ($this->token !== null) {
                $this->call("$this->token.close", '[]', 2);
            }
        } catch (ArchillesException) {
            // The server drops the session on its own.
        }
        $this->token = $this->id = null;
    }

    private function lost(): void
    {
        $wasOnline = $this->id !== null;
        $this->token = $this->id = null;
        if ($wasOnline) {
            $this->fire("\0drop", null);
        }
    }

    private function deliver(array $msg): void
    {
        if ($this->token === null) {
            $this->join();
        }
        try {
            $this->post($msg);
        } catch (GoneException) { // not processed, so it is safe to send again
            $this->lost();
            $this->join();
            $this->post($msg);
        }
    }

    private function post(array $msg): void
    {
        $this->call($this->token, self::json([$this->encode($msg)]), $this->timeout);
    }

    /** Handles one message, fetching more when none are waiting. */
    private function step(float $deadline): void
    {
        if (!$this->inbox) {
            $this->fetch($deadline);
        }
        if ($this->inbox) {
            $this->handle(array_shift($this->inbox));
        }
    }

    private function fetch(float $deadline): void
    {
        for ($failures = 1; ; $failures++) {
            $left = $deadline - microtime(true);
            if ($left <= 0) {
                throw new TimeoutException('no answer in time');
            }
            try {
                $frames = $this->call($this->token === null ? 'poll' : "$this->token.$this->received", null, $left);
                break;
            } catch (NetworkException $e) { // the server sends again whatever did not arrive
                if ($failures > 3) {
                    throw $e;
                }
                usleep(100000 * 2 ** $failures);
            }
        }
        foreach ($frames as $frame) {
            if ($this->token === null && is_string($frame) && str_starts_with($frame, '[0,')) {
                $this->token = json_decode($frame, true)[2];
            }
            $this->received++;
            $this->inbox[] = $frame;
        }
    }

    private function call(string $control, ?string $body, float $timeout): array
    {
        curl_reset($this->curl);
        curl_setopt_array($this->curl, [
            CURLOPT_URL => $this->base . (str_contains($this->base, '?') ? '&' : '?') . "_oxi=$control",
            CURLOPT_RETURNTRANSFER => true,
            CURLOPT_NOSIGNAL => true,
            CURLOPT_TIMEOUT_MS => max(1, (int) ($timeout * 1000)),
        ] + ($body === null ? [] : [CURLOPT_POSTFIELDS => $body, CURLOPT_HTTPHEADER => ['Content-Type: text/plain', 'Expect:']]));
        $text = curl_exec($this->curl);
        if ($text === false) {
            $error = curl_error($this->curl);
            throw curl_errno($this->curl) === CURLE_OPERATION_TIMEDOUT ? new TimeoutException($error) : new NetworkException($error);
        }
        $status = curl_getinfo($this->curl, CURLINFO_RESPONSE_CODE);
        if ($status === 404) {
            throw new GoneException('session ended');
        }
        if ($status !== 200) {
            throw new ArchillesException("HTTP $status");
        }
        return json_decode($text, true, 512, JSON_THROW_ON_ERROR);
    }

    private static function json(mixed $value): string
    {
        return json_encode($value, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES | JSON_PRESERVE_ZERO_FRACTION);
    }

    private function encode(array $msg): string|array
    {
        $slot = is_string($msg[0]) ? 1 : 2;
        $data = $msg[$slot] ?? null;
        if (!$data instanceof Bytes) {
            return self::json($msg);
        }
        $msg[$slot] = null;
        $head = self::json($msg);
        return ['b' => base64_encode(pack('N', strlen($head)) . $head . $data->data)];
    }

    private function decode(string|array $frame): array
    {
        if (is_string($frame)) {
            return json_decode($frame, true, 512, JSON_THROW_ON_ERROR);
        }
        $raw = base64_decode($frame['b']);
        $size = unpack('N', $raw)[1];
        $msg = json_decode(substr($raw, 4, $size), true, 512, JSON_THROW_ON_ERROR);
        $msg[is_string($msg[0]) ? 1 : 2] = new Bytes(substr($raw, 4 + $size));
        return $msg;
    }

    private function fire(string $name, mixed $data): mixed
    {
        $results = array_map(fn ($fn) => $fn($data), $this->handlers[$name] ?? []);
        return $results[0] ?? null;
    }

    private function handle(string|array $frame): void
    {
        $msg = $this->decode($frame);
        [$kind, $a, $b] = $msg + [null, null, null];
        if (is_string($kind)) {
            $value = $this->fire($kind, $a);
            if (count($msg) > 2 && isset($this->handlers[$kind])) {
                $this->deliver([1, $b, $value]);
            }
            return;
        }
        switch ($kind) {
            case 0:
                $this->id = $a;
                $this->maxBytes = isset(explode('-', $b)[1]) ? (int) explode('-', $b)[1] : null;
                $this->fire("\0join", null);
                foreach (array_keys($this->streams) as $stream) {
                    $this->sync((string) $stream);
                }
                break;
            case 1: $this->acks[$a] = $b; break;
            case 2: $this->fire("\0direct", ['from' => $a, 'data' => $b]); break;
            case 4: throw new RefusedException('the server refused this client');
            case 5: $this->saved($a, $b, $msg[3] ?? [], $msg[4] ?? false); break;
            case 6: $this->saved[$a] = $b; break;
            case 8: $this->acks[$a] = new ArchillesException($b); break;
        }
    }

    private function sync(string $stream): void
    {
        $this->streams[$stream]['syncing'] = true;
        $this->post([5, $stream, $this->streams[$stream]['last']]);
    }

    private function saved(string $stream, ?int $prev, array $rows, bool $more): void
    {
        if (!isset($this->streams[$stream])) {
            return;
        }
        $s = &$this->streams[$stream];
        if ($prev === null) {
            unset($this->streams[$stream]);
            throw new RefusedException("not allowed to read $stream");
        }
        if ($rows) {
            $s['seen'] = max($s['seen'], end($rows)[0]);
        }
        if ($prev > $s['last']) { // something is missing
            if (!$s['syncing']) {
                $this->sync($stream);
            }
            return;
        }
        foreach ($rows as [$seq, $data]) {
            if ($seq > $s['last']) {
                $s['last'] = $seq;
                ($s['fn'])($data, $seq);
            }
        }
        if ($more || $s['last'] < $s['seen']) {
            $this->sync($stream);
        } else {
            $s['syncing'] = false;
        }
    }
}
