-- Per-order totals fit NUMERIC(18, 4). Lifetime value sums up to INTEGER
-- order_count such totals. Allow ten additional integer digits so the sum
-- fits, keeping the four fractional digits and .NET decimal round-trip.
ALTER TABLE read_models.customer_summary
    ALTER COLUMN lifetime_value_amount TYPE NUMERIC(28, 4);
