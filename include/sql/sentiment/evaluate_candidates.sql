SELECT
    n.id AS article_id,
    n.mongo_uuid AS mongo_uuid,
    n.company_id AS company_id,
    c.name AS company_name,
    n.title AS title,
    n.description AS description,
    n.snippet AS snippet
FROM {news_table} n
JOIN {company_table} c ON c.id = n.company_id
LEFT JOIN {evaluation_table} se
    ON se.article_id = n.id AND se.model_name = %s
WHERE (n.published_at >= %s OR n.fetched_at >= %s)
  AND n.published_at < %s
  AND se.id IS NULL
  {ticker_clause}
ORDER BY n.published_at DESC
