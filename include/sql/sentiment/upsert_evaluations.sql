INSERT INTO {evaluation_table} (
    article_id,
    model_name,
    is_relevant,
    sentiment_score,
    sentiment_label,
    evaluated_at
)
VALUES (%s, %s, %s, %s, %s, NOW() AT TIME ZONE 'UTC')
ON CONFLICT (article_id, model_name)
DO UPDATE SET
    is_relevant = EXCLUDED.is_relevant,
    sentiment_score = EXCLUDED.sentiment_score,
    sentiment_label = EXCLUDED.sentiment_label,
    evaluated_at = EXCLUDED.evaluated_at
