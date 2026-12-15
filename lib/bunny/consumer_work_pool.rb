# frozen_string_literal: true

module Bunny
  # Thread pool that dispatches consumer deliveries. Not supposed to be shared between channels
  # or threads.
  #
  # Every channel its own consumer pool.
  #
  # @private
  class ConsumerWorkPool

    #
    # API
    #

    attr_reader :threads
    attr_reader :size
    attr_reader :abort_on_exception

    def self.build(*args, idle_timeout: nil)
      return new(*args) unless idle_timeout

      LazyConsumerWorkPool.new(*args, idle_timeout: idle_timeout)
    end

    def initialize(size = 1, abort_on_exception = false, shutdown_timeout = 60)
      @size  = size
      @abort_on_exception = abort_on_exception
      @shutdown_timeout = shutdown_timeout
      @shutdown_mutex = ::Mutex.new
      @shutdown_conditional = ::ConditionVariable.new
      @queue = ::Queue.new
      @paused = false
      @running = false
    end

    def fresh
      ConsumerWorkPool.build(@size, @abort_on_exception, @shutdown_timeout, idle_timeout: @idle_timeout)
    end

    def submit(callable = nil, &block)
      @queue.push(callable || block)
    end

    def start
      @threads = []

      @size.times do
        t = Thread.new(&method(:run_loop))
        t.abort_on_exception = true if abort_on_exception
        @threads << t
      end

      @running = true
    end

    def running?
      @running
    end

    def backlog
      @queue.length
    end

    def busy?
      !@queue.empty?
    end

    def shutdown(wait_for_workers = false)
      was_running = running?
      @running = false

      @size.times do
        submit do |*args|
          throw :terminate
        end
      end

      return if !(wait_for_workers && @shutdown_timeout && was_running)

      @shutdown_mutex.synchronize do
        @shutdown_conditional.wait(@shutdown_mutex, @shutdown_timeout) if busy?
      end
    end

    def join(timeout = nil)
      (@threads || []).each { |t| t.join(timeout) }
    end

    def pause
      @running = false
      @paused = true
    end

    def resume
      @running = true
      @paused = false

      @threads.each { |t| t.run }
    end

    def kill
      @running = false

      (@threads || []).each { |t| t.kill }
    end

    protected

    def dispatch(callable)
      callable.call
    rescue ::StandardError => e
      $stderr.puts e.class.name
      $stderr.puts e.message
    end

    def run_loop
      catch(:terminate) do
        loop do
          Thread.stop if @paused
          dispatch(@queue.pop)
        end
      end

      @shutdown_mutex.synchronize do
        @shutdown_conditional.signal unless busy?
      end
    end
  end
end
