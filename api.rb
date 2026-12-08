# frozen_string_literal: true

require 'json'
require_relative 'events'

module LabApi
  class InvalidProduct < StandardError; end

  MAX_BIGINT = (2**63) - 1

  SWAGGER_PAGE = <<~HTML.freeze
    <!doctype html>
    <html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
    <title>Lab 2 — Swagger UI</title><link rel="stylesheet" href="/swagger/swagger-ui.css"></head>
    <body><div id="swagger-ui"></div><script src="/swagger/swagger-ui-bundle.js"></script>
    <script>SwaggerUIBundle({ url: '/openapi.json', dom_id: '#swagger-ui', validatorUrl: null });</script>
    </body></html>
  HTML

  PRODUCT_COLUMNS = 'id, name, price_cents AS "priceCents", updated_at AS "updatedAt", version, published_version AS "publishedVersion"'.freeze

  POSTGRES_QUERY = <<~SQL.freeze
    SELECT #{PRODUCT_COLUMNS}
    FROM products
    ORDER BY id DESC
    LIMIT 20
  SQL

  INSERT_PRODUCT = <<~SQL.freeze
    INSERT INTO products (name, price_cents) VALUES ($1, $2)
    RETURNING #{PRODUCT_COLUMNS}
  SQL

  UPDATE_PRODUCT = <<~SQL.freeze
    UPDATE products SET name = COALESCE($1, name), price_cents = COALESCE($2, price_cents)
    WHERE id = $3
    RETURNING #{PRODUCT_COLUMNS}
  SQL

  def self.product_schema(id_field, postgres: false)
    integer = { type: 'integer', format: 'int64' }
    properties = { id_field => integer, name: { type: 'string' }, priceCents: integer,
                   updatedAt: { type: 'string', format: 'date-time' }, version: integer }
    properties[:publishedVersion] = integer if postgres
    { type: 'object', properties: properties }
  end

  def self.list_operation(database, schema)
    { get: { summary: "Read the latest 20 products in #{database}", tags: [database],
             responses: {
               '200' => { description: 'Product records', content: { 'application/json' => {
                 schema: { type: 'array', items: schema }
               } } },
               '503' => { description: 'Database temporarily unavailable' }
             } } }
  end

  def self.openapi
    { openapi: '3.0.3', info: { title: 'Lab 2 — Product synchronization', version: '1.0.0',
                               description: 'Write products to PostgreSQL and read their asynchronously synchronized MongoDB projections.' },
      paths: { '/postgres/products' => list_operation('PostgreSQL', product_schema('id', postgres: true))
          .merge(post: write_operation(create: true)),
               '/postgres/products/{id}' => { patch: write_operation(create: false) },
               '/mongo/products' => list_operation('MongoDB', product_schema('_id')),
               '/kafka/messages' => kafka_message_operation,
               '/kafka/messages/{partition}/{offset}/replay' => kafka_replay_operation } }
  end

  def self.kafka_message_operation
    { get: {
      summary: 'Inspect recent events in the Kafka topic', tags: ['Kafka'],
      description: 'Read the tail of a partition or all partitions without committing offsets.',
      parameters: [
        { name: 'partition', in: 'query', description: 'Leave blank to inspect all partitions.',
          schema: { type: 'integer', minimum: 0 } },
        { name: 'limit', in: 'query', description: 'Maximum messages per partition.',
          schema: { type: 'integer', minimum: 1, maximum: 20, default: 10 } }
      ],
      responses: {
        '200' => { description: 'Messages grouped by partition, including key, offset and payload' },
        '400' => { description: 'Invalid partition or limit' },
        '503' => { description: 'Kafka temporarily unavailable' }
      }
    } }
  end

  def self.kafka_replay_operation
    offset = { type: 'integer', format: 'int64', minimum: 0 }
    properties = { topic: { type: 'string' }, partition: { type: 'integer' }, originalOffset: offset,
                   newOffset: offset, key: { type: 'string' }, version: { type: 'integer', format: 'int64' },
                   payload: product_schema('id'), consumerCommitted: { type: 'boolean', nullable: true },
                   mongoDocumentCount: { type: 'integer', minimum: 0, nullable: true } }
    { post: {
      summary: 'Replay an existing Kafka event', tags: ['Kafka'],
      description: 'Copy the key and payload at the selected offset into the same partition. The response includes the new offset and, when confirmed, the MongoDB document count after processing.',
      parameters: %w[partition offset].map do |name|
        { name: name, in: 'path', required: true, schema: { type: 'integer', format: 'int64', minimum: 0 } }
      end,
      responses: {
        '202' => { description: 'Event republished to Kafka', content: { 'application/json' => {
          schema: { type: 'object', properties: properties }
        } } },
        '400' => { description: 'Invalid partition or offset' },
        '404' => { description: 'Original event not found at this offset' },
        '422' => { description: 'Original message is not a valid product event' },
        '503' => { description: 'Kafka operation could not be confirmed' }
      }
    } }
  end

  def self.write_operation(create:)
    schema = { type: 'object', additionalProperties: false, minProperties: 1,
               properties: { name: { type: 'string', minLength: 1 },
                             priceCents: { type: 'integer', format: 'int64', minimum: 0, maximum: MAX_BIGINT } } }
    schema[:required] = %w[name priceCents] if create
    operation = {
      summary: create ? 'Create a product in PostgreSQL' : 'Change a product in PostgreSQL', tags: ['PostgreSQL'],
      requestBody: { required: true, content: { 'application/json' => {
        schema: schema, example: create ? { name: 'Keyboard', priceCents: 120_000 } : { priceCents: 135_000 }
      } } },
      responses: {
        (create ? '201' : '200') => { description: 'Product record', content: { 'application/json' => {
          schema: product_schema('id', postgres: true)
        } } },
        '422' => { description: 'Invalid product data' },
        '415' => { description: 'Expected application/json' },
        '503' => { description: 'Database temporarily unavailable' }
      }
    }
    unless create
      operation[:parameters] = [{ name: 'id', in: 'path', required: true,
                                  schema: { type: 'integer', format: 'int64', minimum: 1, maximum: MAX_BIGINT } }]
      operation[:responses]['404'] = { description: 'Product not found' }
    end
    operation
  end

  def self.postgres_query(sql, parameters = [])
    PG.connect(ENV.fetch('POSTGRES_DSN')) do |connection|
      connection.type_map_for_results = PG::BasicTypeMapForResults.new(connection)
      connection.exec_params(sql, parameters).map do |row|
        row['updatedAt'] = row.fetch('updatedAt').iso8601(6)
        row
      end
    end
  end

  def self.product_fields(request, create:)
    body = JSON.parse(request.body.to_s, max_nesting: 3)
    allowed = %w[name priceCents]
    unless body.is_a?(Hash) && !body.empty? && (body.keys - allowed).empty? && (!create || body.size == 2)
      raise InvalidProduct, create ? 'Provide name and priceCents.' : 'Provide name, priceCents, or both.'
    end

    name, price = body.values_at('name', 'priceCents')
    if body.key?('name') && !(name.is_a?(String) && !name.strip.empty? && !name.include?("\0"))
      raise InvalidProduct, 'Name must be a non-empty string without NUL characters.'
    end
    if body.key?('priceCents') && !(price.is_a?(Integer) && price.between?(0, MAX_BIGINT))
      raise InvalidProduct, 'priceCents must be a non-negative 64-bit integer.'
    end
    [name&.strip, price]
  rescue JSON::ParserError
    raise InvalidProduct, 'The request body must contain valid JSON.'
  end

  def self.write_product(request, response, id: nil)
    unless request['Content-Type'].to_s.split(';', 2).first.to_s.strip.downcase == 'application/json'
      return json(response, { error: 'Expected application/json' }, 415)
    end

    fields = product_fields(request, create: id.nil?)
    return json(response, postgres_query(INSERT_PRODUCT, fields).first, 201) if id.nil?

    row = postgres_query(UPDATE_PRODUCT, [*fields, id]).first
    row ? json(response, row) : json(response, { error: 'Product not found' }, 404)
  end

  def self.mongo_products
    mongo = Mongo::Client.new(ENV.fetch('MONGO_URL'), server_selection_timeout: 5, socket_timeout: 5)
    mongo[:products].find.sort(_id: -1).limit(20).to_a
  ensure
    mongo&.close
  end

  def self.partition_messages(consumer, topic, partition, limit)
    low, high = consumer.query_watermark_offsets(topic, partition, 1_000)
    start = [low, high - limit].max
    records, complete = read_partition(consumer, topic, partition, start, high)
    messages = records.map do |message|
      { key: message.key&.dup&.force_encoding('UTF-8')&.scrub, partition: partition,
        offset: message.offset, payload: kafka_payload(message.payload) }
    end
    { partition: partition, lowOffset: low, highOffset: high, complete: complete, messages: messages }
  end

  def self.read_partition(consumer, topic, partition, start, stop)
    messages = []
    return [messages, true] if start == stop

    assignment = Rdkafka::Consumer::TopicPartitionList.new
    assignment.add_topic_and_partitions_with_offsets(topic, { partition => start })
    consumer.assign(assignment)

    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2
    while Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
      message = consumer.poll(200)
      next unless message && message.partition == partition && message.offset >= start

      return [messages, true] if message.offset >= stop

      messages << message
      return [messages, true] if message.offset == stop - 1
    end
    [messages, false]
  end

  def self.kafka_payload(payload)
    return nil unless payload

    text = payload.dup.force_encoding('UTF-8').scrub
    JSON.parse(text)
  rescue JSON::ParserError
    text
  end

  def self.kafka_messages(request, response)
    count = Integer(ENV.fetch('KAFKA_PARTITIONS'), 10)
    limit = Integer(request.query.fetch('limit', '10'), 10, exception: false)
    return json(response, { error: 'limit must be an integer from 1 to 20' }, 400) unless limit&.between?(1, 20)

    partitions = 0...count
    if request.query.key?('partition')
      partition = Integer(request.query.fetch('partition'), 10, exception: false)
      return json(response, { error: 'Invalid partition' }, 400) unless partitions.cover?(partition)

      partitions = [partition]
    end

    topic = ENV.fetch('KAFKA_TOPIC')
    consumer = kafka_reader
    json(response, { topic: topic, partitions: partitions.map { |part| partition_messages(consumer, topic, part, limit) } })
  rescue Rdkafka::RdkafkaError => error
    warn "Kafka inspection failed: #{error.code}"
    json(response, { error: 'Kafka temporarily unavailable' }, 503)
  ensure
    consumer&.close
  end

  def self.kafka_reader(group = 'ruby-products-swagger-v18')
    Rdkafka::Config.new(
      'bootstrap.servers' => ENV.fetch('KAFKA_BOOTSTRAP'), 'group.id' => group,
      'enable.auto.commit' => false, 'enable.auto.offset.store' => false
    ).consumer
  end

  def self.replay_verification(topic, partition, offset, id)
    reader = kafka_reader(ENV.fetch('KAFKA_CONSUMER_GROUP'))
    partitions = Rdkafka::Consumer::TopicPartitionList.new
    partitions.add_topic(topic, [partition])
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 3
    while Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
      committed = Array(reader.committed(partitions, 500).to_h[topic]).first&.offset
      if committed && committed > offset
        commit_confirmed = true
        mongo = Mongo::Client.new(ENV.fetch('MONGO_URL'), server_selection_timeout: 5, socket_timeout: 5)
        return { consumerCommitted: true, mongoDocumentCount: mongo[:products].count_documents('_id' => id) }
      end
      sleep 0.25
    end
    { consumerCommitted: false, mongoDocumentCount: nil }
  rescue Rdkafka::RdkafkaError, Mongo::Error => error
    warn "Replay verification unavailable: #{error.class}"
    { consumerCommitted: commit_confirmed, mongoDocumentCount: nil }
  ensure
    reader&.close
    mongo&.close
  end

  def self.replay_kafka_message(response, partition, offset)
    unless partition < Integer(ENV.fetch('KAFKA_PARTITIONS'), 10) && offset <= MAX_BIGINT
      return json(response, { error: 'Invalid partition or offset' }, 400)
    end

    topic = ENV.fetch('KAFKA_TOPIC')
    reader = kafka_reader
    low, high = reader.query_watermark_offsets(topic, partition, 1_000)
    return json(response, { error: 'Original event not found' }, 404) unless offset >= low && offset < high

    messages, complete = read_partition(reader, topic, partition, offset, offset + 1)
    return json(response, { error: 'Timed out reading the original event' }, 503) unless complete

    message = messages.first
    return json(response, { error: 'Original event not found' }, 404) unless message

    begin
      event = ProductEvent.decode(message.key, message.payload)
    rescue ArgumentError, JSON::ParserError
      return json(response, { error: 'Original message is not a valid product event' }, 422)
    end

    producer = Rdkafka::Config.new(
      'bootstrap.servers' => ENV.fetch('KAFKA_BOOTSTRAP'), 'enable.idempotence' => true,
      'message.timeout.ms' => 10_000
    ).producer
    report = producer.produce(topic: topic, partition: partition, key: message.key, payload: message.payload)
      .wait(max_wait_timeout_ms: 12_000)
    result = { topic: topic, partition: report.partition, originalOffset: offset, newOffset: report.offset,
               key: message.key, version: event.fetch('version'), payload: event }
    json(response, result.merge(replay_verification(topic, report.partition, report.offset, event.fetch('id'))), 202)
  rescue Rdkafka::RdkafkaError, Rdkafka::AbstractHandle::WaitTimeoutError => error
    warn "Kafka replay could not be confirmed: #{error.class}"
    json(response, { error: 'Kafka replay could not be confirmed' }, 503)
  ensure
    reader&.close
    producer&.close
  end

  def self.json(response, body, status = 200)
    response.status = status
    response['Content-Type'] = 'application/json; charset=utf-8'
    response.body = JSON.generate(body)
  end

  def self.handle(request, response)
    case [request.request_method, request.path]
    when ['GET', '/']
      response['Content-Type'] = 'text/html; charset=utf-8'
      response.body = SWAGGER_PAGE
    when ['GET', '/openapi.json'] then json(response, openapi)
    when ['GET', '/postgres/products'] then json(response, postgres_query(POSTGRES_QUERY))
    when ['GET', '/mongo/products'] then json(response, mongo_products)
    when ['GET', '/kafka/messages'] then kafka_messages(request, response)
    when ['POST', '/postgres/products'] then write_product(request, response)
    else
      replay = %r{\A/kafka/messages/([0-9]{1,19})/([0-9]{1,19})/replay\z}.match(request.path)
      if request.request_method == 'POST' && replay
        return replay_kafka_message(response, Integer(replay[1], 10), Integer(replay[2], 10))
      end

      match = %r{\A/postgres/products/([1-9][0-9]{0,18})\z}.match(request.path)
      if request.request_method == 'PATCH' && match && (id = Integer(match[1], 10)) <= MAX_BIGINT
        return write_product(request, response, id: id)
      end
      json(response, { error: 'Not found' }, 404)
    end
  rescue InvalidProduct => error
    json(response, { error: error.message }, 422)
  rescue PG::Error, Mongo::Error => error
    warn "Database request failed: #{error.class}"
    json(response, { error: 'Database temporarily unavailable' }, 503)
  end

  def self.run
    require 'mongo'
    require 'pg'
    require 'rdkafka'
    require 'time'
    require 'webrick'

    server = WEBrick::HTTPServer.new(BindAddress: '0.0.0.0', Port: 8080)
    server.mount('/swagger', WEBrick::HTTPServlet::FileHandler, File.join(__dir__, 'swagger'))
    handler = Class.new(WEBrick::HTTPServlet::AbstractServlet) do
      def service(request, response)
        LabApi.handle(request, response)
      end
    end
    server.mount('/', handler)
    %w[INT TERM].each { |signal| Signal.trap(signal) { server.shutdown } }
    server.start
  end
end

LabApi.run if $PROGRAM_NAME == __FILE__
