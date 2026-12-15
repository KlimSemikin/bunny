# frozen_string_literal: true

require "bunny"

describe Bunny::LazyConsumerWorkPool do
  let(:pool) { described_class.new(1, false, 1, idle_timeout: 0.01) }
  let(:results) { Queue.new }

  before { pool.start }
  after { pool.kill }

  it "retires idle threads and wakes on the next delivery" do
    expect(pool.threads).to be_empty
    pool.submit { results << Thread.current }
    first = results.pop(timeout: 1)
    expect(first.join(1)).to eq(first)
    expect(pool).to be_running
    pool.submit { results << Thread.current }
    expect(results.pop(timeout: 1)).to be_a(Thread)
  end

  it "delivers once and in order when submissions race with retirement" do
    100.times do |i|
      pool.submit { results << i }
      sleep 0.01
    end
    pool.shutdown(true)
    expect(results.size).to eq(100)
    expect(100.times.map { results.pop }).to eq((0...100).to_a)
  end

  it "drains pending work, rejects late submissions and supports restarting" do
    gate = Queue.new
    pool.submit { gate.pop; results << 1 }
    pool.submit { results << 2 }
    pool.shutdown
    expect(pool.submit { results << 3 }).to be_falsey
    gate << true
    pool.shutdown(true)
    expect(pool.threads).to be_empty
    pool.start
    pool.submit { results << 4 }
    pool.shutdown(true)
    expect(3.times.map { results.pop(timeout: 1) }).to eq([1, 2, 4])
  end

  it "allows cancellation from the consumer itself" do
    pool.submit { pool.shutdown(true); results << :done }
    expect(results.pop(timeout: 1)).to eq(:done)
  end

  it "preserves lazy dispatch after recovery" do
    replacement = pool.fresh
    replacement.start
    expect(replacement.threads).to be_empty
    replacement.submit { results << Thread.current }
    expect(results.pop(timeout: 1).join(1)).to be_a(Thread)
  ensure
    replacement&.kill
  end

  it "keeps blocking subscriptions alive even without an active thread" do
    waiter = Thread.new { pool.join }
    expect(waiter.join(0.05)).to be_nil
    pool.shutdown
    expect(waiter.join(1)).to eq(waiter)
  ensure
    waiter&.kill
  end

  it "bounds graceful shutdown while a delivery is blocked" do
    blocked = described_class.new(1, false, 0.02, idle_timeout: 1)
    blocked.start
    blocked.submit { results << Thread.current; sleep }
    worker = results.pop(timeout: 1)
    closer = Thread.new { blocked.shutdown(true) }
    expect(closer.join(1)).to eq(closer)
    expect(worker).to be_alive
    blocked.kill
    expect(worker.join(1)).to eq(worker)
  ensure
    blocked&.kill
  end

  it "drains exactly the submissions accepted while shutting down" do
    gate = Queue.new
    producers = 4.times.map do |producer|
      Thread.new do
        gate.pop
        100.times.filter_map do |i|
          id = producer * 100 + i
          Thread.pass
          id if pool.submit { results << id }
        end
      end
    end
    closer = Thread.new { gate.pop; pool.shutdown(true) }
    5.times { gate << true }
    accepted = producers.flat_map(&:value)
    closer.value

    expect(pool.threads).to be_empty
    expect(results.size.times.map { results.pop }).to match_array(accepted)
  end

  it "replaces an unexpectedly exiting worker with pending deliveries" do
    gate = Queue.new
    pool.submit { gate.pop; Thread.exit }
    pool.submit { results << :pending }
    gate << true
    expect(results.pop(timeout: 1)).to eq(:pending)
  end

  it "finishes the previous join even if a new subscription starts immediately" do
    gate = Queue.new
    pool.submit { results << :started; gate.pop }
    expect(results.pop(timeout: 1)).to eq(:started)
    waiter = Thread.new { pool.join }
    expect(waiter.join(0.05)).to be_nil
    pool.shutdown
    pool.start
    pool.submit { results << :new }
    gate << true
    expect(waiter.join(1)).to eq(waiter)
    expect(results.pop(timeout: 1)).to eq(:new)
    expect(pool).to be_running
  ensure
    gate << true
    waiter&.kill
  end

  it "holds deliveries while paused and drains them on resume" do
    pool.pause
    pool.submit { results << :resumed }
    expect(results.pop(timeout: 0.05)).to be_nil
    pool.resume
    expect(results.pop(timeout: 1)).to eq(:resumed)
  end

  it "limits parallel dispatch and drains all deliveries during shutdown" do
    parallel = described_class.new(2, false, 1, idle_timeout: 0.1)
    parallel.start
    gate = Queue.new
    3.times { parallel.submit { results << Thread.current; gate.pop } }
    first = results.pop(timeout: 1)
    second = results.pop(timeout: 1)
    expect(first).to be_a(Thread)
    expect(second).to be_a(Thread)
    expect(second).not_to eq(first)
    expect(parallel.threads.size).to eq(2)
    3.times { gate << true }
    parallel.shutdown(true)
    expect(results.size).to eq(1)
    expect(parallel.threads).to be_empty
  ensure
    parallel&.kill
  end

  it "keeps the original pool as the default" do
    expect(Bunny::ConsumerWorkPool.build(1, false, 1)).to be_instance_of(Bunny::ConsumerWorkPool)
    expect(Bunny::ConsumerWorkPool.build(1, false, 1, idle_timeout: 30)).to be_instance_of(described_class)
  end

  it "releases join even when killed before the worker enters its block" do
    pool.submit { sleep }
    pool.kill
    waiter = Thread.new { pool.join }
    expect(waiter.join(1)).to eq(waiter)
    expect(pool.threads).to be_empty
  ensure
    waiter&.kill
  end
end
