ALTER TABLE sales ADD COLUMN processed_at TIMESTAMPTZ;

CREATE INDEX idx_sales_panel ON sales(processed_at DESC) WHERE status = 'PROCESSED';
