# frozen_string_literal: true

require 'json'
require 'fileutils'
require 'open3'
require 'securerandom'
require 'tempfile'
require 'time'
require_relative 'events'

module Demo
  extend self

  ROOT = __dir__
  KAFKA_BIN = '/opt/kafka/bin/'
  TOPIC = 'products-v18'

  def compose(*arguments, input: '')
    output, error, status = Open3.capture3('docker', 'compose', *arguments, stdin_data: input, chdir: ROOT)
    raise "Docker Compose: #{error.empty? ? output.strip : error.strip}" unless status.success?

    output.strip
  end

  def eventually(label)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 75
    loop do
      result = yield
      return result unless result.nil?

      raise "Timed out waiting for #{label}" if Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline

      sleep 1
    end
  end

  def sql(statement)
    compose('exec', '-T', 'postgres', 'psql', '-XqAt', '-v', 'ON_ERROR_STOP=1',
            '-U', 'lab', '-d', 'sync_lab', '-c', statement)
  end

  def postgres_snapshot(id)
    JSON.parse(sql(<<~SQL))
      SELECT json_build_object(
        'id', id, 'name', name, 'priceCents', price_cents, 'updatedAt', updated_at,
        'version', version, 'publishedVersion', published_version
      ) FROM products WHERE id = #{id};
    SQL
  end

  def mongo_snapshot(id)
    expression = "const id = NumberLong('#{id}'); " \
                 'print(EJSON.stringify({doc: db.products.findOne({_id: id}), ' \
                 'count: db.products.countDocuments({_id: id})}));'
    JSON.parse(compose('exec', '-T', 'mongo', 'mongosh', '--quiet', 'sync_lab', '--eval', expression))
  end

  def wait_application(id, version, action, after: nil)
    pattern = /Applied id=#{id} version=#{version} action=#{action} partition=(\d+) offset=(\d+)/
    eventually("id=#{id}, version=#{version}, action=#{action}") do
      positions = compose('logs', '--no-color', 'consumer').scan(pattern).map { |row| row.map(&:to_i) }
      if after
        raise 'A product event went to a different Kafka partition.' if positions.any? { |row| row[0] != after[0] }

        positions.find { |row| row[1] > after[1] }
      else
        positions.first
      end
    end
  end

  def kafka_event(position)
    partition, offset = position
    output = compose('exec', '-T', 'kafka', KAFKA_BIN + 'kafka-console-consumer.sh',
                     '--bootstrap-server', 'kafka:29092', '--topic', TOPIC,
                     '--partition', partition.to_s, '--offset', offset.to_s, '--max-messages', '1',
                     '--timeout-ms', '12000', '--property', 'print.key=true')
    key, payload = output.split("\t", 2)
    [key, ProductEvent.decode(key, payload)]
  end

  def replay(key, event)
    compose('exec', '-T', 'kafka', KAFKA_BIN + 'kafka-console-producer.sh',
            '--bootstrap-server', 'kafka:29092', '--topic', TOPIC,
            '--property', 'parse.key=true', '--property', 'key.separator=:',
            input: "#{key}:#{JSON.generate(event)}\n")
  end

  def projection(event)
    event.reject { |field, _| field == 'id' }.merge('_id' => event.fetch('id'))
  end

  def check_projection(id, position, version, name, price)
    key, event = kafka_event(position)
    unless key == id.to_s && event.values_at('id', 'version', 'name', 'priceCents') == [id, version, name, price]
      raise "Unexpected Kafka event: #{event.inspect}"
    end

    document = mongo_snapshot(id)
    unless document == { 'doc' => projection(event), 'count' => 1 }
      raise "Unexpected MongoDB document: #{document.inspect}"
    end

    row = eventually('PostgreSQL to record the published version') do
      candidate = postgres_snapshot(id)
      candidate if candidate.fetch('publishedVersion') == version
    end
    fields = %w[id version name priceCents]
    unless row.values_at(*fields) == event.values_at(*fields) &&
           Time.iso8601(row.fetch('updatedAt')) == Time.iso8601(event.fetch('updatedAt'))
      raise "Unexpected PostgreSQL row: #{row.inspect}"
    end

    puts "  PostgreSQL  ID #{id}, version #{version}, price #{price} kopecks"
    puts "  Kafka       key #{key}, partition #{position[0]}, offset #{position[1]}"
    puts "  MongoDB     1 document at version #{version}"
    snapshot = {
      'postgresql' => row,
      'kafka' => kafka_record(position, key, event),
      'mongodb' => document
    }
    [key, event, snapshot]
  end

  def kafka_record(position, key, event)
    { 'topic' => TOPIC, 'partition' => position[0], 'offset' => position[1],
      'key' => key, 'event' => event }
  end

  def verify_replay(id, position, key, event, latest)
    actual_key, actual_event = kafka_event(position)
    raise 'Kafka returned an unexpected event during replay.' unless [actual_key, actual_event] == [key, event]

    document = mongo_snapshot(id)
    unless document == { 'doc' => projection(latest), 'count' => 1 }
      raise 'The replay changed the document or created a duplicate.'
    end

    puts "  Kafka       version #{event.fetch('version')}, partition #{position[0]}, offset #{position[1]}"
    puts "  MongoDB     1 document remains at version #{latest.fetch('version')}"
    { 'kafka' => kafka_record(position, actual_key, actual_event), 'mongodb' => document }
  end

  def save_result(directory, evidence)
    id = evidence.fetch('id')
    timestamp = Time.now.utc.strftime('%Y%m%dT%H%M%S%6NZ')
    FileUtils.mkdir_p(directory)
    path = File.join(directory, "demo-#{id}-#{timestamp}.json")
    Tempfile.create(['kafka-demo-', '.tmp'], directory, encoding: 'UTF-8') do |temp|
      temp.puts(JSON.pretty_generate(evidence))
      temp.close
      File.rename(temp.path, path)
    end
    path
  end

  def run(output_directory: File.join(ROOT, 'output'))
    name = "Keyboard-#{SecureRandom.hex(4)}"
    updated_name = "#{name}-V2"
    puts 'Lab 2 - Variant 18'
    puts "PostgreSQL -> Kafka (#{TOPIC}) -> MongoDB"
    puts "\n1. Insert a product"
    id = Integer(sql("INSERT INTO products (name, price_cents) VALUES ('#{name}', 120000) RETURNING id;"))
    inserted = wait_application(id, 1, 'inserted')
    key, original, inserted_snapshot = check_projection(id, inserted, 1, name, 120000)

    puts "\n2. Update the product"
    sql("UPDATE products SET name = '#{updated_name}', price_cents = 135000 WHERE id = #{id};")
    updated = wait_application(id, 2, 'updated', after: inserted)
    _, latest, updated_snapshot = check_projection(id, updated, 2, updated_name, 135000)

    puts "\n3. Replay the version 2 event"
    replay(key, latest)
    repeated = wait_application(id, 2, 'unchanged', after: updated)
    repeated_snapshot = verify_replay(id, repeated, key, latest, latest)

    puts "\n4. Replay the stale version 1 event"
    replay(key, original)
    stale = wait_application(id, 1, 'unchanged', after: repeated)
    stale_snapshot = verify_replay(id, stale, key, original, latest)

    evidence = {
      'id' => id,
      'verifiedAt' => Time.now.utc.iso8601,
      'insert' => inserted_snapshot,
      'update' => updated_snapshot,
      'duplicate' => repeated_snapshot,
      'stale' => stale_snapshot
    }
    path = save_result(output_directory, evidence)
    puts "\nAll 4 checks passed."
    puts "Report: #{path}"
    path
  end
end

if $PROGRAM_NAME == __FILE__
  $stdout.sync = true
  begin
    Demo.run
  rescue StandardError => error
    warn "Demo failed: #{error.message}"
    exit 1
  end
end
