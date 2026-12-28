# Archilles for Ruby and Rails

Client for [Archilles](https://github.com/Ibeneme/archilles) real-time servers, over plain HTTP with no dependencies.

```ruby
Archilles.open("https://example.com/backend?key=#{ENV.fetch("BACKEND_KEY")}") do |io|
  io.request("to", ["order-42", "shipped", { eta: "Friday" }])
end
```

The server decides what `to` does. See [sending to rooms from a backend](https://github.com/Ibeneme/archilles#sending-to-rooms-from-rails-php-or-any-backend).
