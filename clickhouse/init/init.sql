CREATE TABLE IF NOT EXISTS customer_churn.customer_churn_scores
(
    customer_id UInt64,
    gender String,
    seniorcitizen UInt8,
    partner String,
    dependents String,
    tenure Int64,
    phoneservice String,
    multiplelines String,
    internetservice String,
    onlinesecurity String,
    onlinebackup String,
    deviceprotection String,
    techsupport String,
    streamingtv String,
    streamingmovies String,
    contract String,
    paperlessbilling String,
    paymentmethod String,
    monthlycharges Float64,
    totalcharges Float64,
    load_ts DateTime64(3),
    churn UInt8,
    churn_proba Float32
)
ENGINE = MergeTree
ORDER BY (customer_id, load_ts);