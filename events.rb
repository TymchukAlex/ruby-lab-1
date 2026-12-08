# frozen_string_literal: true

require 'json'
require 'time'

module ProductEvent
  MAX_BIGINT = (2**63) - 1
  FIELDS = %w[name priceCents updatedAt version].freeze

  def self.decode(key, payload)
    event = JSON.parse(payload)
    raise ArgumentError, 'Expected a JSON object.' unless event.is_a?(Hash)

    { 'id' => 1, 'priceCents' => 0, 'version' => 1 }.each do |field, minimum|
      value = event[field]
      unless value.is_a?(Integer) && value.between?(minimum, MAX_BIGINT)
        raise ArgumentError, "Invalid value for #{field}."
      end
    end

    raise ArgumentError, 'The Kafka key does not match the product ID.' unless key == event.fetch('id').to_s
    name = event['name']
    raise ArgumentError, 'The product name must be a non-empty string.' unless name.is_a?(String) && !name.strip.empty?

    timestamp = event['updatedAt']
    unless timestamp.is_a?(String) && timestamp.match?(/(?:Z|[+-]\d{2}:\d{2})\z/)
      raise ArgumentError, 'updatedAt must include a time zone.'
    end

    Time.iso8601(timestamp)
    event
  end

  def self.update_pipeline(event)
    is_newer = { '$lt' => [{ '$ifNull' => ['$version', 0] }, event.fetch('version')] }
    changes = FIELDS.to_h do |field|
      [field, { '$cond' => [is_newer, { '$literal' => event.fetch(field) }, "$#{field}"] }]
    end
    [{ '$set' => changes }]
  end
end
