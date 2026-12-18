require 'json'
require 'time'

module Citron
  # Write each breadcrumb before the risky work. A native crash bypasses Ruby
  # rescue/ensure; the supervisor can still report the child's actual exit status.
  class Diagnostics
    attr_reader :request_id, :attempt

    def self.log(event, error: nil, snapshot: false, **fields)
      if error
        # Exception messages and source snippets can contain user input.
        fields[:exception] = error.class.name
        fields[:errno] = error.errno if error.is_a?(SystemCallError)
        fields[:stack] = Array(error.backtrace_locations).first(12).map do |loc|
          "#{File.basename(loc.path)}:#{loc.lineno}:#{loc.base_label}"
        end
      end
      fields.merge!(resources) if snapshot || error
      warn "citron_diag #{JSON.generate(time: Time.now.utc.iso8601(3), event: event, pid: Process.pid, **fields)}"
    rescue StandardError
      # Broken diagnostic output must never interrupt generation or recovery.
      nil
    end

    def self.resources
      info = {}
      # Linux stat field 39; the command name in field 2 can contain spaces.
      info[:sampled_cpu] = Integer(File.read('/proc/thread-self/stat').rpartition(') ').last.split[36])
      info[:ram_available_mib] = File.read('/proc/meminfo')[/^MemAvailable:\s+(\d+)/, 1].to_i / 1024
      Dir.glob('/sys/class/drm/card*/device/mem_info_vram_total').each do |path|
        total = File.read(path).to_i
        used = File.read(path.sub(/total$/, 'used')).to_i
        info[:vram_free_mib] ||= {}
        info[:vram_free_mib][path.split('/')[-3]] = (total-used) / 1048576
      end
      info
    rescue SystemCallError, ArgumentError
      info
    end

    def initialize(request_id, attempt, worker_pid = Process.pid)
      @request_id, @attempt, @worker_pid = request_id, attempt, worker_pid
      @started = clock
    end

    def log(event, **fields)
      Diagnostics.log(event, request_id: @request_id, attempt: @attempt, worker_pid: @worker_pid,
                      elapsed_ms: clock - @started, **fields)
    end

    def stage(name, **fields)
      log(:stage, stage: name, snapshot: true, **fields)
    end

    private def clock = Process.clock_gettime(Process::CLOCK_MONOTONIC, :millisecond)
  end
end
