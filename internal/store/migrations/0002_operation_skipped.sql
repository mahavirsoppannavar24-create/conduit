-- An operation that was not run because its precondition did not hold (a
-- reconciliation of a connection that requires authorization) is recorded as
-- skipped, with the reason in error. It is neither a success nor a failure.
ALTER TABLE conduit.operations DROP CONSTRAINT operations_state_check;
ALTER TABLE conduit.operations ADD CONSTRAINT operations_state_check
    CHECK (state IN ('pending', 'running', 'done', 'failed', 'skipped'));
