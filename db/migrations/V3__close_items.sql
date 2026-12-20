ALTER TABLE items ADD COLUMN is_closed boolean NOT NULL DEFAULT false;

CREATE INDEX moderation_results_item_idx ON moderation_results (item_id);
