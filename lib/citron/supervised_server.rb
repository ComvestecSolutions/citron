require 'socket'
require_relative 'server'

module Citron
  # Keep HTTP connections and queued requests outside the Ruby/native GPU process.
  # The worker has one slot, its own prompt cache, and no network listener.
  class SupervisedServer < Server
    Request = Struct.new(:path, :body, :headers) do
      def request_method = 'POST'
      def [](key) = headers[key]
    end

    def self.worker(control, engine)
      # Snapshot the read-only endpoints so they remain responsive during prefill.
      control.puts JSON.generate(engine.send(:properties))
      loop do
        begin
          control.write('.') # idle; the previous generation has unwound
          channel = control.recv_io(UNIXSocket)
        rescue Errno::EPIPE, Errno::ECONNRESET
          break
        rescue SocketError
          break if control.eof? # supervisor shut down while idle
          raise
        end
        begin
          path, headers, request_id, attempt = JSON.parse(channel.readline)
          trace = Diagnostics.new(request_id, attempt)
          trace.stage(:request_parse)
          response = WEBrick::HTTPResponse.new(WEBrick::Config::HTTP)
          engine.handle(Request.new(path, channel.read, headers), response, trace: trace)
          if response.chunked?
            channel.puts 'stream'
            response.body.call(channel)
          else
            channel.puts JSON.generate([response.status, response.body.bytesize])
            channel.write(response.body)
          end
        rescue Errno::EPIPE, Errno::ECONNRESET
          # A disconnected client must not invalidate other sessions.
        ensure
          channel.close
        end
      end
    ensure
      engine.close
    end

    def initialize(path, **options)
      @path, @options = path, options
      @capacity, @created = options.fetch(:context_size), Time.now.to_i
      @slot = Mutex.new
      start_worker
      @name = @properties.fetch('model_alias')
    end

    def close
      @control&.close
      return unless @worker
      unless @worker.join(0.1)
        signal_worker('TERM')
        unless @worker.join(3)
          signal_worker('KILL')
          @worker.join
        end
      end
      @worker = @worker_pid = nil
    end

    def handle(req, res)
      return super unless req.request_method == 'POST' && %w[/v1/chat/completions /v1/completions].include?(req.path)
      headers = {'content-type'=>req['content-type'], 'x-conversation-id'=>req['x-conversation-id']}
      request_id = SecureRandom.hex(12)
      res['X-Citron-Request-Id'] = request_id
      body = req.body.to_s
      Diagnostics.log(:queued, request_id: request_id, model: @name, endpoint: req.path)
      @slot.synchronize do
        1.upto(2) do |attempt|
          begin
            start_worker unless @worker
            trace = Diagnostics.new(request_id, attempt, @worker_pid)
            header = JSON.generate([req.path, headers, request_id, attempt])
            return exchange(header, body, res, trace)
          rescue EOFError, IOError, SystemCallError, JSON::ParserError => e
            Diagnostics.log(:before_output_failure, request_id: request_id, attempt: attempt,
                            worker_pid: @worker_pid, retry: attempt == 1, error: e)
            close
          end
        end
        res['Content-Type'] = 'application/json'
        error(res, 500, 'Inference worker failed twice before output', 'worker_failed')
      end
    end

    private

    def properties = @properties
    def busy? = @slot.locked? || (!!@worker && !@control.wait_readable(0))

    def signal_worker(signal)
      return unless @worker.alive?
      Diagnostics.log(:supervisor_signal, worker_pid: @worker_pid, signal: signal)
      Process.kill(signal, @worker_pid)
    rescue Errno::ESRCH
      # The child finished between the liveness check and signal delivery.
    end

    def worker_command = [RbConfig.ruby, __FILE__]

    def start_worker
      @control, child = UNIXSocket.pair
      pid = Process.spawn(*worker_command, 3 => child)
      child.close
      @worker_pid = pid
      Diagnostics.log(:worker_start, worker_pid: pid, model: @options[:model_id], ruby: RUBY_VERSION, snapshot: true)
      @worker = Thread.new do
        _, status = Process.wait2(pid)
        Diagnostics.log(:worker_exit, worker_pid: pid, model: @options[:model_id], exit_code: status.exitstatus,
                        signal: status.signaled? ? Signal.signame(status.termsig) : nil, core_dumped: status.coredump?, snapshot: true)
      end
      @control.puts JSON.generate([@path, @options])
      raise IOError, 'worker startup timed out' unless @control.wait_readable(120)
      @properties = JSON.parse(@control.readline)
      Diagnostics.log(:worker_ready, worker_pid: pid, model: @properties['model_alias'])
    rescue StandardError => e
      Diagnostics.log(:startup_failure, worker_pid: pid, error: e)
      child&.close
      close
      raise
    end

    # An independent channel per request lets a cancelled stream close the
    # worker's output socket without disturbing the next request's framing.
    def exchange(header, body, res, trace)
      raise EOFError unless @control.read(1) == '.'
      trace.log(:dispatched)
      io, peer = UNIXSocket.pair
      @control.send_io(peer)
      peer.close
      io.puts header
      io.write(body)
      io.close_write
      line = io.readline
      if line == "stream\n"
        prepare_stream(io, res, trace)
        io = nil # the response proc now owns it
      else
        status, size = JSON.parse(line)
        payload = io.read(size)
        raise EOFError unless payload&.bytesize == size
        res.status = status
        res['Content-Type'] = 'application/json'
        res.body = payload
        trace.log(:response, status: status, bytes: size)
      end
    ensure
      peer&.close
      io&.close
    end

    def prepare_stream(io, res, trace)
      # WEBrick commits HTTP 200 before invoking the body proc. Keep the initial
      # assistant role and prefill progress private until we have a real event.
      prefix = +''
      loop do
        frame = io.readline("\n\n")
        raise EOFError unless frame.end_with?("\n\n")
        event = JSON.parse(frame.delete_prefix('data: '))
        if event['error']
          trace.log(:stream_error, status: 500, output_started: false)
          io.close
          res['Content-Type'] = 'application/json'
          return error(res, 500, 'Inference failed')
        end
        prefix << frame
        next if event['prompt_progress'] || event.dig('choices', 0, 'delta') == {'role'=>'assistant'}
        break
      end
      res['Content-Type'] = 'text/event-stream'
      res['Cache-Control'] = 'no-cache'
      res.chunked = true
      res.body = proc do |socket|
        socket.write(prefix)
        bytes = prefix.bytesize
        loop do
          begin
            frame = io.gets("\n\n")
          rescue IOError, SystemCallError => e
            read_error = e
            frame = nil
          end
          unless frame&.end_with?("\n\n")
            trace.log(:after_output_failure, bytes: bytes, retry: false, error: read_error || EOFError.new, snapshot: true)
            socket.write("data: #{JSON.generate(error: {type: 'server_error', code: 'worker_lost', message: 'Inference interrupted after partial output'})}\n\n")
            break
          end
          socket.write(frame)
          bytes += frame.bytesize
          if frame == "data: [DONE]\n\n"
            trace.log(:stream_end, bytes: bytes)
            break
          end
        end
      rescue IOError, SystemCallError => e
        trace.log(:client_disconnect, bytes: bytes || 0, error: e)
        raise
      ensure
        io.close
      end
    end
  end
end

if __FILE__ == $PROGRAM_NAME
  control = UNIXSocket.for_fd(3)
  path, options = JSON.parse(control.readline, symbolize_names: true)
  options[:cache_storage] = options[:cache_storage].to_sym if options[:cache_storage]
  Citron::SupervisedServer.worker(control, Citron::Server.new(path, **options))
end
