require_relative "../../clients/ruby/lib/archilles"

def check(what, got, want) = got == want || abort("FAILED #{what}: #{got.inspect}")

Archilles.open(ARGV[0]) do |c|
  c.on("question") { |d| d + 1 }
  check "json echo", c.request("echo", { "a" => ["é", nil] }), { "a" => ["é", nil] }
  bytes = (0..255).to_a.pack("C*")
  check "binary echo", c.request("echo", bytes), bytes
  check "server request", c.request("ask me"), 42
  [[Archilles::Error, -> { c.request("fail") }], [ArgumentError, -> { c.publish("s", "x" * 70_000) }]].each do |error, bad|
    bad.call
    abort "FAILED: expected #{error}"
  rescue error => e
    abort "FAILED: #{e.class}" if e.is_a?(Archilles::TimedOut)
  end
  saved, live = [], []
  c.subscribe("s") { |d, seq| saved << [d, seq] }
  check "publish", (1..20).map { |i| c.publish("s", i, id: i.to_s) }, (1..20).to_a
  check "publish twice", c.publish("s", 20, id: "20"), 20
  c.on("m") { |d| live << d; c.stop if live.size == 10 }
  first = c.id
  begin
    c.emit("cut")
  rescue Archilles::Error
    nil # the connection may die before the answer
  end
  c.listen
  check "missed messages", live, (1..10).to_a
  check "same session", c.id, first
  check "publish after cut", c.publish("s", 21), 21
  c.request("echo", 1)
  check "saved messages", saved, (1..21).map { |i| [i, i] }
end
puts "conformance ok"
