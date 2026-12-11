SELECT EXISTS (
    SELECT 1 FROM main.sqlite_schema WHERE type='index' AND name='gateway_published_revision' COLLATE NOCASE
), EXISTS (
    SELECT 1 FROM pragma_index_list('gateway_publications', 'main') i
    WHERE i.name='gateway_published_revision' COLLATE NOCASE AND i."unique"=0 AND i.partial=0
      AND (SELECT group_concat(COALESCE(name || ':' || upper(coll) || ':' || "desc", '?'), ',' ORDER BY seqno)
           FROM pragma_index_xinfo(i.name, 'main') WHERE "key"=1)
          = 'namespace:BINARY:0,capability_id:BINARY:0,public_revision:BINARY:0'
)
