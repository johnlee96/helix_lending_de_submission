-- Singular test: Find all loan_ids in payments table that don't exist in loans table
-- This identifies orphaned foreign keys that violate referential integrity

SELECT DISTINCT p.loan_id
FROM {{ source('raw', 'payments') }} p
LEFT JOIN {{ source('raw', 'loans') }} l ON p.loan_id = l.loan_id
WHERE l.loan_id IS NULL
  AND p.loan_id IS NOT NULL
ORDER BY p.loan_id
