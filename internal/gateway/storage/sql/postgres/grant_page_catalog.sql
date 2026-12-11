WITH candidate AS (
    SELECT c.oid, c.relam FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname=pg_catalog.current_schema() AND c.relname='gateway_grants_permission_page'
)
SELECT EXISTS (SELECT 1 FROM candidate), EXISTS (
    SELECT 1 FROM candidate c JOIN pg_catalog.pg_index i ON i.indexrelid=c.oid
    JOIN pg_catalog.pg_am m ON m.oid=c.relam
    WHERE i.indrelid='gateway_grants'::regclass AND m.amname='btree'
      AND i.indisvalid AND i.indisready AND NOT i.indisunique AND i.indpred IS NULL
      AND i.indnkeyatts=4 AND i.indnatts=4
      AND (SELECT array_agg(a.attname::text ORDER BY k.n)
           FROM generate_series(0,3) AS k(n)
           JOIN pg_catalog.pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[k.n]
           JOIN pg_catalog.pg_opclass o ON o.oid=i.indclass[k.n]
           WHERE i.indcollation[k.n]=a.attcollation AND i.indoption[k.n]=0 AND o.opcdefault)
          = ARRAY['namespace','permission','kind','subject']
)
