-- The run a stuck report was made for, and at most one open run per
-- conversation.

ALTER TABLE intake_conversations
    ADD COLUMN stuck_run_id TEXT NOT NULL DEFAULT '';

CREATE UNIQUE INDEX intake_runs_open_per_conversation
    ON intake_runs (tenant_id, conversation_id)
    WHERE outcome = '';
