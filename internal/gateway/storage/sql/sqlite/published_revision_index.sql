CREATE INDEX gateway_published_revision
    ON gateway_publications(namespace, capability_id, public_revision);
