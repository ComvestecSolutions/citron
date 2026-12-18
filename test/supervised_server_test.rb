require_relative '../lib/citron/supervised_server'

# Exercise the real process boundary, without a model or GPU.
if ARGV.first == '--test-worker'
  class TestEngine
    def initialize(attempt) = @attempt = attempt
    def properties = {model_alias: 'test-model'}
    def close; end

    def handle(req, res, trace:)
      mode = JSON.parse(req.body).fetch('mode')
      if mode == 'killed' && @attempt == 1
        trace.stage(:graph_bind)
        Process.kill('KILL', Process.pid)
      end
      exit! 42 if mode == 'always_fail' || (mode == 'early' && @attempt == 1)
      if mode == 'invalid'
        res.status = 400
        res.body = JSON.generate(error: 'invalid')
      elsif mode == 'early'
        res.body = JSON.generate(attempt: @attempt, key: req['x-conversation-id'])
      else
        res.chunked = true
        res.body = proc do |io|
          emit = ->(delta) { io.write("data: #{JSON.generate(id: @attempt, choices: [{delta: delta}])}\n\n") }
          emit.call(role: 'assistant')
          io.write("data: {\"prompt_progress\":{}}\n\n")
          exit! 42 if mode == 'prefill' && @attempt == 1
          if mode == 'tool'
            emit.call(tool_calls: [{index: 0}])
            exit! 42
          end
          emit.call(content: 'ok')
          io.write("data: [DONE]\n\n")
        end
      end
    end
  end
  control = UNIXSocket.for_fd(3)
  control.readline
  Citron::SupervisedServer.worker(control, TestEngine.new(Integer(ARGV.last)))
  exit
end

require 'minitest/autorun'
require 'stringio'
require 'timeout'

class SupervisedServerTest < Minitest::Test
  class Listener < Citron::SupervisedServer
    attr_reader :attempt

    def worker_command
      @attempt = (@attempt || 0) + 1
      [RbConfig.ruby, __FILE__, '--test-worker', @attempt.to_s]
    end
  end

  def setup
    @listener = Listener.new('test', context_size: 128)
  end

  def teardown = @listener.close

  def request(mode, socket: nil)
    Timeout.timeout(10) do
      req = Citron::SupervisedServer::Request.new('/v1/chat/completions', JSON.generate(mode: mode),
        {'content-type'=>'application/json', 'x-conversation-id'=>'session'})
      res = WEBrick::HTTPResponse.new(WEBrick::Config::HTTP)
      @listener.handle(req, res)
      return [res.status, JSON.parse(res.body)] unless res.chunked?
      io = socket || StringIO.new
      res.body.call(io)
      [res.status, io.string.split("\n\n").map { |line| line == 'data: [DONE]' ? :done : JSON.parse(line.delete_prefix('data: ')) }]
    end
  end

  def diagnostics(log)
    log.lines.grep(/^citron_diag /).map { |line| JSON.parse(line.delete_prefix('citron_diag ')) }
  end

  def test_crash_correlates_worker_signal_stage_and_retry_without_request_data
    # The child inherits stderr at spawn time, not when it receives a request.
    @listener.close
    _, log = capture_subprocess_io do
      @listener = Listener.new('test', context_size: 128)
      assert_equal :done, request('killed').last.last
    end
    events = diagnostics(log)
    failure = events.find { |e| e['event'] == 'before_output_failure' }
    assert failure.fetch('retry')
    assert_equal 1, failure['attempt']
    worker_exit = events.find { |e| e['event'] == 'worker_exit' }
    assert_equal 'KILL', worker_exit['signal']
    assert_equal failure['worker_pid'], worker_exit['worker_pid']
    same_request = events.select { |e| e['request_id'] == failure.fetch('request_id') }
    assert same_request.any? { |e| e['stage'] == 'graph_bind' && e['pid'] == worker_exit['worker_pid'] }
    assert same_request.any? { |e| e['event'] == 'stream_end' && e['attempt'] == 2 && e['worker_pid'] != worker_exit['worker_pid'] }
    refute_match(/killed|session/, log)
  end

  def test_client_disconnect_is_not_a_worker_crash
    socket = StringIO.new
    socket.close
    _, log = capture_subprocess_io { assert_raises(IOError) { request('ok', socket: socket) } }
    assert_includes diagnostics(log).map { |e| e['event'] }, 'client_disconnect'
    refute_includes log, 'before_output_failure'
    assert_equal :done, request('ok').last.last
    assert_equal 1, @listener.attempt
  end

  def test_restart_preserves_nonstream_request_and_conversation_header
    assert_equal [200, {'attempt'=>2, 'key'=>'session'}], request('early')
    assert_equal [400, {'error'=>'invalid'}], request('invalid')
    assert_equal 2, @listener.attempt
  end

  def test_concurrent_streams_survive_worker_loss_during_prefill
    requests = 4.times.map { Thread.new { request('prefill') } }
    requests.map(&:value).each do |status, frames|
      assert_equal 200, status
      assert_equal 4, frames.size
      assert_equal 2, frames.first['id']
      assert_equal 'assistant', frames.first.dig('choices', 0, 'delta', 'role')
      assert_equal 'ok', frames[2].dig('choices', 0, 'delta', 'content')
      assert_equal :done, frames.last
    end
    assert_equal 2, @listener.attempt
  end

  def test_never_replay_a_tool_call
    status, frames = request('tool')
    assert_equal 200, status
    assert_equal 1, frames.count { |frame| frame.dig('choices', 0, 'delta', 'tool_calls') }
    assert_equal 'worker_lost', frames.last.dig('error', 'code')
    assert_equal 1, @listener.attempt
    assert_equal :done, request('ok').last.last
  end

  def test_bounded_retries_do_not_return_empty_success
    status, error = request('always_fail')
    assert_equal 500, status
    assert_equal 'worker_failed', error.dig('error', 'code')
    assert_equal 2, @listener.attempt
    assert_equal :done, request('ok').last.last
  end
end
