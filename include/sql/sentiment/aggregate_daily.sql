INSERT INTO {daily_table} (
    company_id,
    date,
    model_name,
    article_count,
    relevant_count,
    avg_sentiment_score,
    max_sentiment_score,
    min_sentiment_score,
    positive_count,
    negative_count,
    neutral_count,
    calculated_at
)
SELECT
    n.company_id,
    DATE(n.published_at) AS date,
    se.model_name,
    COUNT(*) AS article_count,
    COUNT(*) FILTER (WHERE se.is_relevant IS TRUE) AS relevant_count,
    AVG(se.sentiment_score) AS avg_sentiment_score,
    MAX(se.sentiment_score) AS max_sentiment_score,
    MIN(se.sentiment_score) AS min_sentiment_score,
    COUNT(*) FILTER (WHERE se.sentiment_label = 'positive') AS positive_count,
    COUNT(*) FILTER (WHERE se.sentiment_label = 'negative') AS negative_count,
    COUNT(*) FILTER (WHERE se.sentiment_label = 'neutral') AS neutral_count,
    NOW() AS calculated_at
FROM {news_table} n
JOIN {evaluation_table} se ON se.article_id = n.id
WHERE n.published_at >= %s
  AND n.published_at < %s
  {model_clause}
GROUP BY n.company_id, DATE(n.published_at), se.model_name
ON CONFLICT (company_id, date, model_name)
DO UPDATE SET
    article_count = EXCLUDED.article_count,
    relevant_count = EXCLUDED.relevant_count,
    avg_sentiment_score = EXCLUDED.avg_sentiment_score,
    max_sentiment_score = EXCLUDED.max_sentiment_score,
    min_sentiment_score = EXCLUDED.min_sentiment_score,
    positive_count = EXCLUDED.positive_count,
    negative_count = EXCLUDED.negative_count,
    neutral_count = EXCLUDED.neutral_count,
    calculated_at = EXCLUDED.calculated_at
