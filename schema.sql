CREATE TABLE products (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text NOT NULL CHECK (name ~ '[^[:space:]]'),
    price_cents bigint NOT NULL CHECK (price_cents >= 0),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    published_version bigint NOT NULL DEFAULT 0 CHECK (published_version BETWEEN 0 AND version)
);

CREATE FUNCTION refresh_product_version() RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF ROW(NEW.name, NEW.price_cents) IS DISTINCT FROM ROW(OLD.name, OLD.price_cents) THEN
        NEW.updated_at := clock_timestamp();
        NEW.version := OLD.version + 1;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER product_changed
BEFORE UPDATE OF name, price_cents ON products
FOR EACH ROW EXECUTE FUNCTION refresh_product_version();

CREATE INDEX products_waiting_to_publish ON products (id)
WHERE published_version < version;
