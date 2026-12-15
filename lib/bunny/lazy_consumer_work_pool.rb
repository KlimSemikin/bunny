# frozen_string_literal: true

require "bunny/consumer_work_pool"

module Bunny
  # Keep the subscription active without retaining a thread on idle channels.
  # @private
  class LazyConsumerWorkPool < ConsumerWorkPool
    # Each subscription owns its deliveries and completion signal. A new start
    # must not extend an earlier join or inherit its pending deliveries.
    Run = Data.define(:queue, :threads, :finished)
    private_constant :Run

    def initialize(*args, idle_timeout:)
      super(*args)
      raise ArgumentError, "idle_timeout must be positive" unless idle_timeout.positive?

      @idle_timeout = idle_timeout
    end

    def start
      @shutdown_mutex.synchronize do
        unless @running
          @queue = ::Queue.new if @queue.closed?
          @run = Run.new(@queue, [], ::Queue.new)
          @running = true
        end
        @paused = false
        @shutdown_conditional.broadcast
      end
    end
    alias resume start

    def pause
      @shutdown_mutex.synchronize { @paused = true }
    end

    def submit(callable = nil, &block)
      @shutdown_mutex.synchronize do
        return false unless @running

        @queue << (callable || block)
        start_worker(@run) if @run.threads.size < @size
        true
      end
    end

    def threads
      @shutdown_mutex.synchronize { @run ? @run.threads.dup : [] }
    end

    def shutdown(wait_for_workers = false)
      run = stop
      run.finished.pop(timeout: @shutdown_timeout) if run && wait_for_workers && @shutdown_timeout
    end

    def join(timeout = nil)
      run = @shutdown_mutex.synchronize { @run }
      run.finished.pop(timeout: timeout) if run
    end

    def kill
      stop(force: true)
    end

    private

    def stop(force: false)
      @shutdown_mutex.synchronize do
        return unless @run

        @running = @paused = false
        @queue.close
        if force
          @queue.clear
          # A thread killed before it starts cannot run its ensure block.
          workers = @run.threads.dup
          @run.threads.clear
        end
        @shutdown_conditional.broadcast
        @run.finished.close if @run.threads.empty?
        workers.each(&:kill) if force
        @run unless @run.threads.include?(Thread.current)
      end
    end

    def start_worker(run)
      run.threads << Thread.new do
        Thread.current.abort_on_exception = abort_on_exception
        while (task = run.queue.pop(timeout: @idle_timeout))
          @shutdown_mutex.synchronize do
            @shutdown_conditional.wait(@shutdown_mutex) while @paused && !run.queue.closed?
          end
          dispatch(task)
        end
      ensure
        retire_worker(run)
      end
    end

    def retire_worker(run)
      @shutdown_mutex.synchronize do
        run.threads.delete(Thread.current)
        # A delivery may have arrived between pop timing out and acquiring the lock.
        start_worker(run) unless run.queue.empty?
        run.finished.close if run.queue.closed? && run.threads.empty?
      end
    end
  end
end
