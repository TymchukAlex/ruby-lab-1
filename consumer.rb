# frozen_string_literal: true

require_relative 'events'

module Consumer
  def self.apply_message(consumer, collection, message)
    event = ProductEvent.decode(message.key, message.payload)
    result = collection.update_one(
      { '_id' => event.fetch('id') },
      ProductEvent.update_pipeline(event),
      upsert: true
    )
    consumer.store_offset(message)
    consumer.commit

    action = if result.upserted_count.positive?
               'inserted'
             elsif result.modified_count.positive?
               'updated'
             else
               'unchanged'
             end
    puts "Applied id=#{event.fetch('id')} version=#{event.fetch('version')} action=#{action} " \
         "partition=#{message.partition} offset=#{message.offset}"
  end

  def self.run
    require 'mongo'
    require 'rdkafka'
    $stdout.sync = true
    topic = ENV.fetch('KAFKA_TOPIC', 'products-v18')
    mongo = Mongo::Client.new(
      ENV.fetch('MONGO_URL'), server_selection_timeout: 5, socket_timeout: 10,
      write: { w: 'majority' }
    )
    mongo.database.command(ping: 1)
    collection = mongo[:products]
    consumer = Rdkafka::Config.new(
      'bootstrap.servers' => ENV.fetch('KAFKA_BOOTSTRAP'),
      'group.id' => ENV.fetch('KAFKA_CONSUMER_GROUP', 'ruby-products-mongo-v18'),
      'auto.offset.reset' => 'earliest',
      'enable.auto.commit' => false,
      'enable.auto.offset.store' => false
    ).consumer
    consumer.subscribe(topic)
    puts "Consumer subscribed to #{topic}"
    consumer.each { |message| apply_message(consumer, collection, message) }
  ensure
    consumer&.close
    mongo&.close
  end
end

Consumer.run if $PROGRAM_NAME == __FILE__
