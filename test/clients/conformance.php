<?php

require __DIR__ . '/../../clients/php/src/Client.php';

use Archilles\Bytes;
use Archilles\Client;
use Archilles\ArchillesException;

error_reporting(E_ALL);
set_error_handler(fn ($no, $text, $file, $line) => throw new ErrorException($text, 0, $no, $file, $line));

function check(string $what, mixed $got, mixed $want): void
{
    if ($got !== $want) {
        echo "FAILED $what: ", var_export($got, true), "\n";
        exit(1);
    }
}

$c = new Client($argv[1]);
$c->on('question', fn ($d) => $d + 1);
check('json echo', $c->request('echo', ['a' => ['é', null]]), ['a' => ['é', null]]);
$bytes = implode('', array_map('chr', range(0, 255)));
check('binary echo', $c->request('echo', new Bytes($bytes))->data, $bytes);
check('server request', $c->request('ask me'), 42);
foreach ([[ArchillesException::class, fn () => $c->request('fail')], [LengthException::class, fn () => $c->publish('s', str_repeat('x', 70000))]] as [$error, $bad]) {
    try {
        $bad();
        $got = 'no error';
    } catch (ArchillesException | LengthException $e) {
        $got = $e::class;
    }
    check('error', $got, $error);
}
$saved = $live = [];
$c->subscribe('s', function ($d, $seq) use (&$saved) { $saved[] = [$d, $seq]; });
check('publish', array_map(fn ($i) => $c->publish('s', $i, "id-$i"), range(1, 20)), range(1, 20));
check('publish twice', $c->publish('s', 20, 'id-20'), 20);
$c->on('m', function ($d) use (&$live, $c) {
    $live[] = $d;
    if (count($live) === 10) {
        $c->stop();
    }
});
$first = $c->id;
try {
    $c->emit('cut');
} catch (ArchillesException) {
    // The connection may die before the answer.
}
$c->listen();
check('missed messages', $live, range(1, 10));
check('same session', $c->id, $first);
check('publish after cut', $c->publish('s', 21), 21);
$c->request('echo', 1);
check('saved messages', $saved, array_map(fn ($i) => [$i, $i], range(1, 21)));
$c->close();
echo "conformance ok\n";
