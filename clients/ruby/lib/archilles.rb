require "json"
require "net/http"
require "openssl"
require "securerandom"

# Client for Archilles servers over plain HTTP. See PROTOCOL.md.
# Pass bytes as binary strings (String#b); everything else is sent as JSON.
module Archilles
  class Error < StandardError; end
  class Gone < Error; end # the server no longer knows this session
  class Refused < Error; end
  class TimedOut < Error; end

  NETWORK_ERRORS = [SystemCallError, IOError, SocketError, Net::OpenTimeout, Net::HTTPBadResponse, OpenSSL::SSL::SSLError].freeze

  # Joins, yields the client and leaves. Made for web requests and jobs.
  def self.join(url, **options)
    client = Client.new(url, **options)
    yield client
  ensure
    client&.leave
  end

  # Not thread-safe: use one client per thread.
  class Client
    attr_reader :id

    def initialize(url, timeout: 5)
      @uri = URI(url.sub(/\Aws/, "http"))
      @timeout = timeout
      @handlers = Hash.new { |h, k| h[k] = [] }
      @acks, @saved, @streams, @inbox = {}, {}, {}, []
      @next_ack = 0
    end

    # What the block returns is the reply if the server asked for one.
    def on(name, &block) = @handlers[name] << block

    def on_join(&block) = @handlers[:join] << block # also after every reconnect
    def on_drop(&block) = @handlers[:drop] << block
    def on_direct(&block) = @handlers[:direct] << block

    def join
      @token = @id = nil
      @received = 0
      @inbox.clear
      deadline = now + @timeout
      step(deadline) until @id
      self
    end

    def send(name, data = nil)
      deliver([name, data])
      nil
    end

    def ask(name, data = nil, timeout: @timeout)
      ack = @next_ack += 1
      deadline = now + timeout
      deliver([name, data, ack])
      step(deadline) until @acks.key?(ack)
      value = @acks.delete(ack)
      raise value if value.is_a?(Error)
      value
    end

    # Returns the message number once the server has saved it.
    # After TimedOut, call it again with the same id: the message is never saved twice.
    def save(stream, data = nil, id: SecureRandom.uuid, timeout: 15)
      deadline = now + timeout
      until @saved.key?(id)
        begin
          join unless @token
          size = JSON.generate([6, stream, id, data]).bytesize
          raise ArgumentError, "too large: the server allows #{@max} bytes" if @max && size > @max
          deliver([6, stream, id, data])
          retry_at = [now + 5, deadline].min
          step(retry_at) until @saved.key?(id)
        rescue Refused
          raise
        rescue Error
          raise if now >= deadline
          sleep 0.2
        end
      end
      @saved.delete(id) || raise(Refused, "not allowed to save to #{stream}")
    end

    # Calls the block with (data, number) for saved messages after `after`, then for live ones, during `listen`.
    def follow(stream, after: 0, &block)
      @streams[stream] = { last: after, seen: after, syncing: false, fn: block }
      sync(stream) if @token
    end

    # Runs handlers and reconnects until `stop` is called from one of them.
    def listen
      @stopped = false
      failures = 0
      until @stopped
        begin
          join unless @token
          step(now + 30)
          failures = 0
        rescue Refused
          raise
        rescue TimedOut
          next
        rescue Error
          lost
          sleep([10, 0.25 * 2**[failures, 6].min].min * rand(0.5..1.0))
          failures += 1
        end
      end
    end

    def stop = @stopped = true

    def leave
      call(:post, "#{@token}.close", "[]", 2) if @token
    rescue Error, *NETWORK_ERRORS
      nil # the server drops the session on its own
    ensure
      @token = @id = nil
      @http&.finish if @http&.started?
    end

    private

    def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

    def lost
      was_online = @id
      @token = @id = nil
      fire(:drop, nil) if was_online
    end

    def deliver(msg)
      join unless @token
      begin
        post(msg)
      rescue Gone # not processed, so it is safe to send again
        lost
        join
        post(msg)
      end
    end

    def post(msg)
      call(:post, @token, JSON.generate([encode(msg)]), @timeout)
    rescue *NETWORK_ERRORS, Net::ReadTimeout => e
      raise Error, "could not send: #{e.message}"
    end

    # Handles one message, fetching more when none are waiting.
    def step(deadline)
      if @inbox.empty?
        fetch(deadline)
      end
      handle(@inbox.shift) unless @inbox.empty?
    end

    def fetch(deadline)
      failures = 0
      begin
        left = deadline - now
        raise TimedOut, "no answer in time" if left <= 0
        frames = call(:get, @token ? "#{@token}.#{@received}" : "poll", nil, left)
        @token ||= frames.filter_map { |f| JSON.parse(f)[2] if f.is_a?(String) && f.start_with?("[0,") }.first
        @received += frames.size
        @inbox.concat(frames)
      rescue Net::ReadTimeout
        raise TimedOut, "no answer in time"
      rescue *NETWORK_ERRORS => e
        raise Error, "connection lost: #{e.message}" if (failures += 1) > 3
        sleep 0.1 * 2**failures
        retry # the server sends again whatever did not arrive
      end
    end

    def call(method, control, body, timeout)
      query = [@uri.query, "_oxi=#{control}"].compact.join("&")
      path = "#{@uri.path.empty? ? '/' : @uri.path}?#{query}"
      unless @http&.started?
        @http = Net::HTTP.new(@uri.host, @uri.port)
        @http.use_ssl = @uri.scheme == "https"
        @http.max_retries = 0
        @http.open_timeout = @timeout
        @http.start
      end
      @http.read_timeout = timeout
      res = method == :get ? @http.get(path) : @http.post(path, body, "Content-Type" => "text/plain")
      raise Gone, "session ended" if res.code == "404"
      raise Error, "HTTP #{res.code}" unless res.code == "200"
      JSON.parse(res.body)
    rescue *NETWORK_ERRORS, Net::ReadTimeout
      @http.finish if @http&.started?
      raise
    end

    def encode(msg)
      slot = msg[0].is_a?(String) ? 1 : 2
      data = msg[slot]
      return JSON.generate(msg) unless data.is_a?(String) && data.encoding == Encoding::BINARY
      head = JSON.generate(msg.each_with_index.map { |v, i| i == slot ? nil : v }).b
      { b: [[head.bytesize].pack("N") + head + data].pack("m0") }
    end

    def decode(frame)
      return JSON.parse(frame) if frame.is_a?(String)
      raw = frame["b"].unpack1("m0")
      size = raw.unpack1("N")
      msg = JSON.parse(raw.byteslice(4, size).force_encoding("UTF-8"))
      msg[msg[0].is_a?(String) ? 1 : 2] = raw.byteslice(4 + size..)
      msg
    end

    def fire(name, data) = @handlers.key?(name) ? @handlers[name].map { |fn| fn.call(data) }.first : nil

    def handle(frame)
      kind, a, b, c, d = msg = decode(frame)
      case kind
      when String
        value = fire(kind, a)
        deliver([1, b, value]) if msg.size > 2 && @handlers.key?(kind)
      when 0
        @id = a
        @max = b[/-(\d+)/, 1]&.to_i
        fire(:join, nil)
        @streams.each_key { |s| sync(s) }
      when 1 then @acks[a] = b
      when 2 then fire(:direct, { "from" => a, "data" => b })
      when 4 then raise Refused, "the server refused this client"
      when 5 then saved(a, b, c, d)
      when 6 then @saved[a] = b
      when 8 then @acks[a] = Error.new(b)
      end
    end

    def sync(stream)
      @streams[stream][:syncing] = true
      post([5, stream, @streams[stream][:last]])
    end

    def saved(stream, prev, rows, more)
      return unless (s = @streams[stream])
      if prev.nil?
        @streams.delete(stream)
        raise Refused, "not allowed to read #{stream}"
      end
      s[:seen] = [s[:seen], rows.last[0]].max unless rows.empty?
      return (sync(stream) unless s[:syncing]) if prev > s[:last] # something is missing
      rows.each do |seq, data|
        next if seq <= s[:last]
        s[:last] = seq
        s[:fn].call(data, seq)
      end
      more || s[:last] < s[:seen] ? sync(stream) : s[:syncing] = false
    end
  end
end
