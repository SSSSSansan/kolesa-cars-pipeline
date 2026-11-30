PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS car_listings (
    listing_id       TEXT    PRIMARY KEY,                      
    url              TEXT    NOT NULL,                         
    brand            TEXT    NOT NULL,                     
    model            TEXT    NOT NULL,                          
    year             INTEGER CHECK (year IS NULL OR year BETWEEN 1960 AND 2100),
    price_kzt        INTEGER NOT NULL CHECK (price_kzt > 0),  
    city             TEXT,
    mileage_km       INTEGER CHECK (mileage_km IS NULL OR mileage_km >= 0),  
    engine_volume_l  REAL    CHECK (engine_volume_l IS NULL OR engine_volume_l > 0),  
    fuel_type        TEXT,                                      
    transmission     TEXT,                                       
    body_type        TEXT,                                     
    posted_date      TEXT,                                     
    scraped_at       TEXT    NOT NULL,                           
    condition        TEXT    CHECK (condition IS NULL OR condition IN ('new', 'used')),
    views            INTEGER CHECK (views IS NULL OR views >= 0),  
    first_loaded_at  TEXT    NOT NULL,                           
    last_loaded_at   TEXT    NOT NULL                            
);

CREATE INDEX IF NOT EXISTS idx_car_listings_brand     ON car_listings (brand);
CREATE INDEX IF NOT EXISTS idx_car_listings_city      ON car_listings (city);
CREATE INDEX IF NOT EXISTS idx_car_listings_price_kzt ON car_listings (price_kzt);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id               TEXT    PRIMARY KEY,                  
    started_at           TEXT    NOT NULL,
    finished_at          TEXT,
    rows_scraped         INTEGER CHECK (rows_scraped IS NULL OR rows_scraped >= 0),
    rows_after_cleaning  INTEGER CHECK (rows_after_cleaning IS NULL OR rows_after_cleaning >= 0),
    rows_loaded          INTEGER CHECK (rows_loaded IS NULL OR rows_loaded >= 0),
    rows_inserted        INTEGER CHECK (rows_inserted IS NULL OR rows_inserted >= 0),
    rows_updated         INTEGER CHECK (rows_updated IS NULL OR rows_updated >= 0),
    rows_rejected        INTEGER CHECK (rows_rejected IS NULL OR rows_rejected >= 0),
    status               TEXT    NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    message              TEXT                                 
);
