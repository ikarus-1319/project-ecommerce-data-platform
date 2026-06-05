-- PostgreSQL Data Warehouse schema for the book analytics pipeline.
-- Use the same PostgreSQL instance from docker-compose or your own warehouse database.

CREATE SCHEMA IF NOT EXISTS book_dw;

CREATE TABLE IF NOT EXISTS book_dw.dim_book (
    book_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    category TEXT,
    product_type TEXT,
    price_excl_tax DOUBLE PRECISION,
    price_incl_tax DOUBLE PRECISION,
    tax DOUBLE PRECISION,
    stock INTEGER,
    rating INTEGER,
    number_of_reviews INTEGER,
    availability TEXT,
    description TEXT,
    ingest_date DATE,
    processed_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS book_dw.dim_category (
    category_id TEXT PRIMARY KEY,
    category_name TEXT NOT NULL,
    product_type TEXT,
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS book_dw.fact_book_daily (
    ingest_date DATE NOT NULL,
    book_id TEXT NOT NULL,
    price_incl_tax DOUBLE PRECISION,
    price_excl_tax DOUBLE PRECISION,
    tax DOUBLE PRECISION,
    stock INTEGER,
    rating INTEGER,
    number_of_reviews INTEGER,
    low_stock_flag BOOLEAN,
    price_band TEXT,
    processed_at TIMESTAMP,
    PRIMARY KEY (ingest_date, book_id)
);

CREATE TABLE IF NOT EXISTS book_dw.fact_category_daily (
    ingest_date DATE NOT NULL,
    category_id TEXT NOT NULL,
    book_count INTEGER,
    avg_price_incl_tax DOUBLE PRECISION,
    avg_price_excl_tax DOUBLE PRECISION,
    avg_rating DOUBLE PRECISION,
    total_stock INTEGER,
    low_stock_books INTEGER,
    total_reviews INTEGER,
    min_price_incl_tax DOUBLE PRECISION,
    max_price_incl_tax DOUBLE PRECISION,
    PRIMARY KEY (ingest_date, category_id)
);

CREATE TABLE IF NOT EXISTS book_dw.fact_rating_distribution (
    ingest_date DATE NOT NULL,
    rating INTEGER NOT NULL,
    total_books INTEGER,
    avg_price DOUBLE PRECISION,
    total_stock INTEGER,
    PRIMARY KEY (ingest_date, rating)
);

CREATE TABLE IF NOT EXISTS book_dw.fact_inventory_health (
    ingest_date DATE NOT NULL,
    category_id TEXT NOT NULL,
    total_stock INTEGER,
    avg_stock DOUBLE PRECISION,
    low_stock_books INTEGER,
    low_stock_ratio DOUBLE PRECISION,
    PRIMARY KEY (ingest_date, category_id)
);
