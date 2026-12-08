# frozen_string_literal: true

require 'minitest/autorun'
require 'minitest/mock'
require 'stringio'
require 'tmpdir'
require_relative 'producer'
require_relative 'consumer'
require_relative 'demo'

class KafkaLabTest < Minitest::Test
  def setup
    @event = {
      'id' => 18, 'name' => '$Keyboard', 'priceCents' => 120_000,
      'updatedAt' => '2026-12-04T18:00:00.000000Z', 'version' => 2
    }
  end

  def test_event_requires_matching_key_and_valid_timestamp
    payload = JSON.generate(@event)
    assert_equal @event, ProductEvent.decode('18', payload)
    assert_raises(ArgumentError) { ProductEvent.decode('19', payload) }
    assert_raises(ArgumentError) do
      ProductEvent.decode('18', JSON.generate(@event.merge('updatedAt' => '2026-12-04T18:00:00')))
    end
  end

  def test_upsert_pipeline_guards_every_field_and_treats_values_as_literals
    guard = { '$lt' => [{ '$ifNull' => ['$version', 0] }, 2] }
    literal = ProductEvent.update_pipeline(@event).first.fetch('$set')
    assert_equal ProductEvent::FIELDS, literal.keys
    ProductEvent::FIELDS.each do |field|
      assert_equal [guard, { '$literal' => @event.fetch(field) }, "$#{field}"], literal.fetch(field).fetch('$cond')
    end
  end

  def test_producer_marks_row_only_after_kafka_delivery
    calls = []
    db = database_stub(calls)
    report = Struct.new(:partition, :offset).new(0, 42)
    handle = Object.new
    handle.define_singleton_method(:wait) do |max_wait_timeout_ms:|
      calls << [:ack, max_wait_timeout_ms]
      report
    end
    producer = Minitest::Mock.new
    producer.expect(:produce, handle, [], topic: 'products-v18', key: '18', payload: JSON.generate(@event))

    capture_io { assert Producer.publish_one(db, producer, 'products-v18') }
    assert_equal [[:ack, 12_000], [:sql, [2, 18]]], calls
    assert_mock producer
  end

  def test_producer_does_not_mark_row_on_delivery_failure
    calls = []
    handle = Object.new
    handle.define_singleton_method(:wait) { |**| raise 'Kafka unavailable' }
    producer = Object.new
    producer.define_singleton_method(:produce) { |**| handle }

    assert_raises(RuntimeError) { Producer.publish_one(database_stub(calls), producer, 'products-v18') }
    assert_empty calls
  end

  def test_consumer_commits_after_mongodb_and_skips_commit_on_failure
    message = Struct.new(:key, :payload, :partition, :offset).new('18', JSON.generate(@event), 0, 7)
    calls = []
    mongo = Object.new
    result = Struct.new(:upserted_count, :modified_count).new(0, 1)
    mongo.define_singleton_method(:update_one) do |filter, pipeline, upsert:|
      calls << [:mongo, filter, pipeline, upsert]
      result
    end
    consumer = Object.new
    consumer.define_singleton_method(:store_offset) { |record| calls << [:offset, record.offset] }
    consumer.define_singleton_method(:commit) { calls << :commit }

    capture_io { Consumer.apply_message(consumer, mongo, message) }
    assert_equal [:mongo, { '_id' => 18 }, ProductEvent.update_pipeline(@event), true], calls[0]
    assert_equal [[:offset, 7], :commit], calls[1..]

    calls.clear
    mongo.define_singleton_method(:update_one) { |*, **| raise 'MongoDB unavailable' }
    assert_raises(RuntimeError) { Consumer.apply_message(consumer, mongo, message) }
    assert_empty calls
  end

  def test_demo_compares_all_three_stores
    event = @event
    row = event.merge('publishedVersion' => 2, 'updatedAt' => '2026-12-04T20:00:00+02:00')
    document = { 'count' => 1, 'doc' => Demo.projection(event) }
    Demo.stub(:kafka_event, ['18', event]) do
      Demo.stub(:postgres_snapshot, row) do
        Demo.stub(:mongo_snapshot, document) do
          capture_io do
            key, actual, evidence = Demo.check_projection(18, [0, 7], 2, '$Keyboard', 120_000)
            assert_equal ['18', event], [key, actual]
            assert_equal row, evidence.fetch('postgresql')
            assert_equal 7, evidence.dig('kafka', 'offset')
          end
          row['priceCents'] = 9
          assert_raises(RuntimeError) { Demo.check_projection(18, [0, 7], 2, '$Keyboard', 120_000) }
        end
      end
    end
  end

  def test_demo_checks_duplicate_and_stale_events_before_saving_evidence
    name = 'Keyboard-aabbccdd'
    original = @event.merge('name' => name, 'version' => 1)
    latest = @event.merge('name' => "#{name}-V2", 'priceCents' => 135_000)
    old_document = { 'doc' => Demo.projection(original), 'count' => 1 }
    new_document = { 'doc' => Demo.projection(latest), 'count' => 1 }
    events = [original, latest, latest, original]
    snapshots = [old_document, new_document, new_document, new_document]
    rows = [original.merge('publishedVersion' => 1), latest.merge('publishedVersion' => 2)]
    statements = []
    replays = []
    order = Minitest::Mock.new
    order.expect(:call, [0, 6], [18, 1, 'inserted'])
    order.expect(:call, [0, 7], [18, 2, 'updated'], after: [0, 6])
    order.expect(:call, [0, 8], [18, 2, 'unchanged'], after: [0, 7])
    order.expect(:call, [0, 9], [18, 1, 'unchanged'], after: [0, 8])

    stubs = {
      sql: ->(statement) { statements << statement; '18' },
      kafka_event: ->(_) { ['18', events.shift] },
      postgres_snapshot: ->(_) { rows.shift },
      mongo_snapshot: ->(_) { snapshots.shift },
      wait_application: ->(*args, **kwargs) { order.call(*args, **kwargs) },
      replay: ->(key, event) { replays << [key, event] }
    }
    Dir.mktmpdir do |directory|
      SecureRandom.stub(:hex, 'aabbccdd') do
        with_demo_stubs(stubs.to_a) do
          capture_io do
            path = Demo.run(output_directory: directory)
            result = JSON.parse(File.read(path, encoding: 'UTF-8'))
            assert_equal 18, result.fetch('id')
            assert_equal [6, 7, 8, 9], %w[insert update duplicate stale].map { |step| result.dig(step, 'kafka', 'offset') }
            assert_equal [1, 2, 2, 1], %w[insert update duplicate stale].map { |step| result.dig(step, 'kafka', 'event', 'version') }
            assert_equal [1, 2, 2, 2], %w[insert update duplicate stale].map { |step| result.dig(step, 'mongodb', 'doc', 'version') }
            assert_equal ['INSERT', 'UPDATE'], statements.map { |statement| statement.split.first }
            assert_equal [['18', latest], ['18', original]], replays
          end
        end
      end
    end
    assert_mock order
  end

  def test_replay_rejects_a_duplicate_document
    event = @event
    Demo.stub(:kafka_event, ['18', event]) do
      Demo.stub(:mongo_snapshot, { 'doc' => Demo.projection(event), 'count' => 2 }) do
        assert_raises(RuntimeError) { Demo.verify_replay(18, [0, 8], '18', event, event) }
      end
    end
  end

  private

  def with_demo_stubs(stubs, &block)
    return block.call if stubs.empty?

    name, implementation = stubs.first
    Demo.stub(name, implementation) { with_demo_stubs(stubs.drop(1), &block) }
  end

  def database_stub(calls)
    db = Object.new
    result = [{ 'id' => '18', 'name' => '$Keyboard', 'price_cents' => '120000',
                'updated_at' => '2026-12-04 18:00:00+00', 'version' => '2' }]
    result.define_singleton_method(:ntuples) { size }
    db.define_singleton_method(:transaction) { |&block| block.call(self) }
    db.define_singleton_method(:exec) { |_, &block| block.call(result) }
    db.define_singleton_method(:exec_params) do |_, args, &block|
      calls << [:sql, args]
      block.call(nil)
    end
    db
  end
end
