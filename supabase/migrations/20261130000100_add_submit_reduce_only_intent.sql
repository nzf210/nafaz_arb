-- Persist the futures reduceOnly bit as part of the immutable submit intent.
-- Existing rows remain NULL and must not be silently backfilled: legacy unresolved
-- futures attempts require evidence-based operator reconciliation.
alter table public.executor_submit_attempts
    add column if not exists reduce_only boolean;

comment on column public.executor_submit_attempts.reduce_only is
'Immutable submit intent flag. Spot intents must be NULL; Global STOP-fenced futures entry intents must explicitly be FALSE. TRUE reduce-only closes use the independent de-risk path and are not Global STOP entry submissions.';
