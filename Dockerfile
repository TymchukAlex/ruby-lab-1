FROM swaggerapi/swagger-ui:v5.36.0 AS swagger-assets
FROM ruby:3.4-slim AS worker
WORKDIR /app
ENV BUNDLE_FROZEN=false
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential pkg-config libssl-dev zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*
COPY Gemfile ./
RUN bundle install
COPY events.rb producer.rb consumer.rb ./
CMD ["bundle", "exec", "ruby", "producer.rb"]

FROM worker AS api
COPY --from=swagger-assets /usr/share/nginx/html/swagger-ui.css /usr/share/nginx/html/swagger-ui-bundle.js ./swagger/
COPY api.rb ./
CMD ["bundle", "exec", "ruby", "api.rb"]
