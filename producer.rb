# frozen_string_literal: true

require_relative 'events'

module Producer
  WORKER_COUNT = 2

  SELECT_PENDING = <<~SQL
    SELECT id::bigint AS id, name, price_cents, updated_at, version
    FROM products WHERE published_version < version
    ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED
  SQL

  def self.publish_one(database, producer, topic, worker: 1)
    delivered = nil
    database.transaction do |connection|
      connection.exec(SELECT_PENDING) do |result|
        if result.ntuples.positive?
          row = result[0]
          event = {
            'id' => Integer(row.fetch('id')),
            'name' => row.fetch('name'),
            'priceCents' => Integer(row.fetch('price_cents')),
            'updatedAt' => Time.parse(row.fetch('updated_at')).utc.iso8601(6),
            'version' => Integer(row.fetch('version'))
          }
          key = event.fetch('id').to_s
          payload = JSON.generate(event)
          report = producer.produce(topic: topic, key: key, payload: payload).wait(max_wait_timeout_ms: 12_000)
          connection.exec_params(
            'UPDATE products SET published_version = $1 WHERE id = $2',
            [event.fetch('version'), event.fetch('id')]
          ) { |_| }
          delivered = [event.fetch('id'), event.fetch('version'), report.partition, report.offset]
        end
      end
    end

    return false unless delivered

    id, version, partition, offset = delivered
    puts "Published id=#{id} version=#{version} partition=#{partition} offset=#{offset} worker=#{worker}"
    true
  end

  def self.run_worker(topic, worker)
    producer = Rdkafka::Config.new(
      'bootstrap.servers' => ENV.fetch('KAFKA_BOOTSTRAP'),
      'enable.idempotence' => true,
      'partitioner' => 'murmur2_random',
      'message.timeout.ms' => 10_000
    ).producer
    PG.connect(ENV.fetch('POSTGRES_DSN')) do |database|
      puts "Producer worker=#{worker} ready for topic #{topic}"
      loop { sleep 1 unless publish_one(database, producer, topic, worker: worker) }
    end
  ensure
    producer&.close
  end

  def self.run_workers(topic)
    threads = Array.new(WORKER_COUNT) do |index|
      Thread.new(index + 1) do |worker|
        Thread.current.abort_on_exception = true
        run_worker(topic, worker)
      end
    end
    threads.each(&:value)
  ensure
    threads&.each { |thread| thread.kill if thread.alive? }
  end

  def self.run
    require 'pg'
    require 'rdkafka'
    $stdout.sync = true
    run_workers(ENV.fetch('KAFKA_TOPIC', 'products-v18'))
  end
end

Producer.run if $PROGRAM_NAME == __FILE__
