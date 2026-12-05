CREATE TABLE links (
    id BIGSERIAL PRIMARY KEY,
    code TEXT NOT NULL,
    target_url TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ,
    disabled BOOLEAN NOT NULL DEFAULT FALSE,
    CONSTRAINT links_code_format CHECK (code ~ '^[A-Za-z0-9]{5,10}$'),
    CONSTRAINT links_url_len CHECK (char_length(target_url) BETWEEN 8 AND 2048)
);

CREATE UNIQUE INDEX links_code_uq ON links (code);
CREATE INDEX links_created_at_idx ON links (created_at DESC);
CREATE INDEX links_cleanup_idx ON links (expires_at) WHERE expires_at IS NOT NULL;
