CREATE TABLE IF NOT EXISTS transaction_results (
    id SERIAL PRIMARY KEY,
    transaction_id VARCHAR(255),
    score FLOAT,
    fraud_flag INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);