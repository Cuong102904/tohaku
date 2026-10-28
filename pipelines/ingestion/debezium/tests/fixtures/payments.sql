-- Bulk rows for the long snapshot case (CDC-08). Everything is scoped by a run-specific prefix and
-- the merchant 'm_bulk' so cleanup can remove exactly these rows. Values are bound, never inlined.

-- name: seed_bulk_intents
INSERT INTO public.payment_intent (payment_id, merchant_id, status, amount, created_at, modified_at)
SELECT %(prefix)s || g, 'm_bulk', 'requires_payment_method', 100,
       now() AT TIME ZONE 'utc', now() AT TIME ZONE 'utc'
FROM generate_series(1, %(n)s) AS g;

-- name: seed_bulk_attempts
INSERT INTO public.payment_attempt (attempt_id, payment_id, merchant_id, status, amount, confirm, created_at, modified_at)
SELECT %(prefix)s || g || '_1', %(prefix)s || g, 'm_bulk', 'started', 100, false,
       now() AT TIME ZONE 'utc', now() AT TIME ZONE 'utc'
FROM generate_series(1, %(n)s) AS g;

-- name: delete_bulk_attempts
DELETE FROM public.payment_attempt WHERE merchant_id = 'm_bulk' AND payment_id LIKE %(prefix)s || '%%';

-- name: delete_bulk_intents
DELETE FROM public.payment_intent WHERE merchant_id = 'm_bulk' AND payment_id LIKE %(prefix)s || '%%';
