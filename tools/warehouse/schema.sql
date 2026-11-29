-- Serving & Analytics Data Warehouse Schema (PostgreSQL 16)
-- Simplified 4-table design for Cold (history = 0) vs Warm (history >= 1) serving,
-- live web interactions, and Flume -> HDFS synchronization.

CREATE TABLE IF NOT EXISTS items (
    parent_asin VARCHAR(32) NOT NULL,
    category VARCHAR(64) NOT NULL,
    item_idx INTEGER,
    title TEXT NOT NULL,
    main_category VARCHAR(128),
    store VARCHAR(256),
    price DOUBLE PRECISION,
    price_status VARCHAR(32),
    average_rating DOUBLE PRECISION,
    rating_number INTEGER DEFAULT 0,
    image_url TEXT,
    description TEXT,
    popularity_rank INTEGER,
    PRIMARY KEY (category, parent_asin)
);

CREATE INDEX IF NOT EXISTS idx_items_category_pop
    ON items (category, popularity_rank ASC NULLS LAST);
CREATE INDEX IF NOT EXISTS idx_items_asin
    ON items (parent_asin);
CREATE INDEX IF NOT EXISTS idx_items_main_cat
    ON items (category, main_category);

CREATE TABLE IF NOT EXISTS users (
    user_id VARCHAR(128) NOT NULL,
    category VARCHAR(64) NOT NULL,
    user_idx INTEGER,
    user_type VARCHAR(16) NOT NULL CHECK (user_type IN ('cold', 'warm')),
    history_count INTEGER NOT NULL DEFAULT 0,
    is_app_user BOOLEAN NOT NULL DEFAULT FALSE,
    persona_label VARCHAR(256),
    PRIMARY KEY (category, user_id)
);

CREATE INDEX IF NOT EXISTS idx_users_category_type
    ON users (category, user_type, is_app_user);

CREATE TABLE IF NOT EXISTS reviews (
    id BIGSERIAL PRIMARY KEY,
    event_id VARCHAR(128) UNIQUE NOT NULL,
    user_id VARCHAR(128) NOT NULL,
    parent_asin VARCHAR(32) NOT NULL,
    category VARCHAR(64) NOT NULL,
    event_type VARCHAR(32) NOT NULL DEFAULT 'review',
    rating DOUBLE PRECISION,
    review_title TEXT,
    review_text TEXT,
    verified_purchase BOOLEAN DEFAULT FALSE,
    helpful_vote INTEGER DEFAULT 0,
    event_time TIMESTAMPTZ NOT NULL,
    ingestion_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    data_split VARCHAR(32) NOT NULL DEFAULT 'train_history',
    flume_synced BOOLEAN NOT NULL DEFAULT TRUE,
    flume_batch_id VARCHAR(128)
);

CREATE INDEX IF NOT EXISTS idx_reviews_user
    ON reviews (category, user_id, data_split, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_reviews_item
    ON reviews (category, parent_asin, helpful_vote DESC, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_reviews_flume_unsynced
    ON reviews (flume_synced, event_time ASC)
    WHERE data_split = 'web_live';
CREATE INDEX IF NOT EXISTS idx_reviews_web_live
    ON reviews (event_time DESC)
    WHERE data_split = 'web_live';

CREATE TABLE IF NOT EXISTS recommendations (
    user_id VARCHAR(128) NOT NULL,
    category VARCHAR(64) NOT NULL,
    model_name VARCHAR(32) NOT NULL,
    top_items JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (category, user_id, model_name)
);
