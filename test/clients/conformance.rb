require_relative "../../clients/ruby/lib/archilles"

def check(what, got, want) = got == want || abort("FAILED #{what}: #{got.inspect}")

Archilles.join(ARGV[0]) do |c|
  c.on("question") { |d| d + 1 }
  check "json echo", c.ask("echo", { "a" => ["é", nil] }), { "a" => ["é", nil] }
  bytes = (0..255).to_a.pack("C*")
  check "binary echo", c.ask("echo", bytes), bytes
  check "server request", c.ask("ask me"), 42
  [[Archilles::Error, -> { c.ask("fail") }], [ArgumentError, -> { c.save("s", "x" * 70_000) }]].each do |error, bad|
    bad.call
    abort "FAILED: expected #{error}"
  rescue error => e
    abort "FAILED: #{e.class}" if e.is_a?(Archilles::TimedOut)
  end
  saved, live = [], []
  c.follow("s") { |d, seq| saved << [d, seq] }
  check "publish", (1..20).map { |i| c.save("s", i, id: i.to_s) }, (1..20).to_a
  check "publish twice", c.save("s", 20, id: "20"), 20
  c.on("m") { |d| live << d; c.stop if live.size == 10 }
  first = c.id
  begin
    c.send("cut")
  rescue Archilles::Error
    nil # the connection may die before the answer
  end
  c.listen
  check "missed messages", live, (1..10).to_a
  check "same session", c.id, first
  check "publish after cut", c.save("s", 21), 21
  c.ask("echo", 1)
  check "saved messages", saved, (1..21).map { |i| [i, i] }
end
puts "conformance ok"
